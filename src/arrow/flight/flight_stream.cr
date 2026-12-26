require "arrow-array"
require "arrow-ipc"
require "arrow-select"
require "./protobuf"
require "./h2_grpc"
require "./inbound_stream"

module Arrow
  module Flight
    # One message of a Flight data stream: a record batch, application-defined metadata, or both.
    #
    # The receiver owns `#batch` and must release it, or call `#release`.
    struct FlightChunk
      # Record batch, or `nil` for a message that carries only metadata.
      getter batch : Arrow::RecordBatch?
      # `FlightData.app_metadata` bytes, or `nil` if the message had none.
      getter app_metadata : Bytes?

      # Creates a `FlightChunk`.
      def initialize(@batch : Arrow::RecordBatch? = nil, @app_metadata : Bytes? = nil)
      end

      # Returns `true` if this message carries no batch.
      def metadata_only? : Bool
        @batch.nil?
      end

      # Releases `#batch`, if any.
      def release : Nil
        @batch.try(&.release)
      end
    end

    # A `BatchStream` whose messages may carry `app_metadata`, with or without a batch.
    #
    # Include it in the stream returned from `FlightService#do_get`, or passed to
    # `FlightClient#do_put`, to send metadata along with the batches. Streams received by clients
    # and servers include it as well, so metadata survives when a stream is passed on.
    # `#next_batch` skips messages without a batch.
    #
    # ```
    # stream = client.do_get(ticket)
    # while chunk = stream.next_chunk
    #   puts String.new(chunk.app_metadata || Bytes.empty)
    #   chunk.release
    # end
    # ```
    module FlightChunkStream
      include Arrow::BatchStream

      # Pulls the next message, or returns `nil` at the end of the stream.
      abstract def next_chunk : FlightChunk?

      # Pulls the next record batch, ignoring metadata.
      def next_batch : Arrow::RecordBatch?
        while chunk = next_chunk
          if batch = chunk.batch
            return batch
          end
        end
        nil
      end
    end

    # In-memory `FlightChunkStream`. Owns the batches of `chunks` until they are taken.
    class ArrayChunkStream
      include FlightChunkStream

      # Schema of the batches.
      getter schema : Arrow::Schema

      # Creates a stream of `chunks`.
      def initialize(@schema : Arrow::Schema, @chunks : Array(FlightChunk))
        @pos = 0
      end

      # :inherit:
      def next_chunk : FlightChunk?
        chunk = @chunks[@pos]?
        @pos += 1 if chunk
        chunk
      end

      # Releases the chunks that were not taken.
      def close : Nil
        while chunk = next_chunk
          chunk.release
        end
      end
    end

    # Receiving half of a Flight data stream: `FlightData` messages decoded as they arrive.
    #
    # The sender is only allowed to send ahead by the HTTP/2 flow-control window, so memory use
    # does not depend on the length of the stream.
    abstract class FlightDataReader
      include FlightChunkStream

      # Metadata-only messages buffered while looking for the schema.
      private MAX_CHUNKS_BEFORE_SCHEMA = 1024

      # Descriptor sent with the first message; only clients send one.
      @descriptor : FlightDescriptor?
      @schema : Arrow::Schema?
      @started = false
      @finished = false
      # Chunks read ahead while looking for the schema.
      @ahead = Deque(FlightChunk).new
      @decoder : Arrow::IPC::MessageDecoder?
      @dictionary_lock = Sync::Mutex.new
      # Size of each dictionary kept by `@decoder`.
      @dictionary_bytes = {} of Int64 => Int64

      # Size of the batches and dictionaries received so far.
      @received_bytes = 0_i64
      # Limit on that size for those who keep all batches.
      @max_collected_bytes : Int64?

      # Least memory a batch or dictionary message is assumed to need, so that a sender of endless
      # empty ones reaches the limit too.
      private MIN_MESSAGE_BYTES = 1024_i64

      # `known_schema` is reused as `#schema` if the stream's schema equals it.
      protected def initialize(
        @pool : Arrow::MemoryPool,
        @known_schema : Arrow::Schema? = nil,
        @inbound : H2Grpc::InboundStream? = nil,
      )
      end

      # Takes the next gRPC message, returning `nil` at the regular end of the stream.
      protected abstract def next_message : H2Grpc::PooledMessage?

      # Returns the descriptor of the stream, waiting for the first message.
      def descriptor : FlightDescriptor
        read_ahead unless @started || @finished
        @descriptor || FlightDescriptor.new
      end

      # Returns the schema of the stream, waiting for it if necessary, or `nil` if the peer never
      # sends one: a `DoExchange` may consist of metadata only.
      def schema? : Arrow::Schema?
        until @schema || @finished
          if @ahead.size >= MAX_CHUNKS_BEFORE_SCHEMA
            raise Error.new("Flight stream sent #{@ahead.size} messages without a schema")
          end
          read_ahead
        end
        @schema
      end

      # Returns the schema of the stream, waiting for it if necessary. A stream without a schema
      # has an empty one.
      def schema : Arrow::Schema
        schema? || (@schema ||= Arrow::Schema.new([] of Arrow::Field))
      end

      # :inherit:
      def next_chunk : FlightChunk?
        if chunk = @ahead.shift?
          return chunk
        end
        read_chunk
      end

      # Raises if what was received so far is too large to be kept as a whole.
      protected def check_collected : Nil
        return unless (limit = @max_collected_bytes) && @received_bytes > limit
        raise H2Grpc::MessageTooLargeError.new(
          "The upload exceeds the #{limit} bytes that this service accepts at once (max_put_bytes of the server)")
      end

      # Discards the rest of the stream.
      def drain : Nil
        while chunk = next_chunk
          chunk.release
        end
      end

      private def read_ahead : Nil
        if chunk = read_chunk(stop_at_schema: true)
          @ahead << chunk
        end
      end

      # Reads up to the next chunk, or with `stop_at_schema` up to the next message of any kind.
      private def read_chunk(stop_at_schema : Bool = false) : FlightChunk?
        while !@finished
          message = next_message
          unless message
            @finished = true
            release_dictionaries
            return nil
          end
          begin
            data = WireCodec.parse_flight_data(message.bytes)
            unless @started
              @started = true
              @descriptor = data.descriptor
            end
            metadata = data.app_metadata.empty? ? nil : data.app_metadata.dup
            batch = accept(data) unless data.header.empty?
            return FlightChunk.new(batch, metadata) if batch || metadata
          ensure
            message.release
            # Another fiber may have closed the stream in the meantime
            release_dictionaries if @finished
          end
          return nil if stop_at_schema
        end
        nil
      end

      # Takes an IPC message, returning its batch if it is a record batch.
      private def accept(data : WireCodec::FlightDataView) : Arrow::RecordBatch?
        case type = WireCodec.message_type(data.header)
        when Arrow::IPC::MESSAGE_HEADER_SCHEMA
          accept_schema(data.header)
          return nil
        when Arrow::IPC::MESSAGE_HEADER_RECORD_BATCH, Arrow::IPC::MESSAGE_HEADER_DICTIONARY_BATCH
        else
          raise UnsupportedError.new("Unsupported Arrow IPC message type #{type} in a Flight stream")
        end

        decoder = @decoder || raise Error.new("Flight stream sent data before its schema")
        bytes = WireCodec.uncompressed_bytes(data.header, data.body)
        limit = @inbound.try(&.max_decompressed_bytes) || H2Grpc::DEFAULT_MAX_DECOMPRESSED_BYTES
        if bytes > limit
          raise H2Grpc::MessageTooLargeError.new("Arrow IPC body of #{bytes} bytes exceeds the limit of #{limit} bytes")
        end
        @received_bytes += Math.max(bytes, MIN_MESSAGE_BYTES)
        charge_dictionary(data.header, bytes) if type == Arrow::IPC::MESSAGE_HEADER_DICTIONARY_BATCH
        decoder.decode(data.header, data.body, @pool)
      rescue ex : FlatBuffers::Error
        raise Error.new("Malformed Arrow IPC message: #{ex.message}", cause: ex)
      end

      private def charge_dictionary(header : Bytes, bytes : Int64) : Nil
        id, delta = WireCodec.dictionary_info(header)
        previous = 0_i64
        total = Math.max(bytes, MIN_MESSAGE_BYTES)
        @dictionary_lock.synchronize do
          previous = @dictionary_bytes[id]? || 0_i64
          total += previous if delta
          @dictionary_bytes[id] = total
        end
        return if @inbound.try(&.budget).try(&.adjust_dictionaries(total - previous)) != false
        raise H2Grpc::MessageTooLargeError.new("The dictionaries of the open Flight streams exceed the connection's memory limit")
      end

      # Forgets the dictionaries received so far. Idempotent.
      protected def release_dictionaries : Nil
        @decoder.try(&.close)
        bytes = @dictionary_lock.synchronize do
          sum = @dictionary_bytes.each_value.sum(0_i64)
          @dictionary_bytes.clear
          sum
        end
        @inbound.try(&.budget).try(&.adjust_dictionaries(-bytes)) if bytes > 0
      end

      private def accept_schema(header : Bytes) : Nil
        schema = WireCodec.decode_schema(header)
        if current = @schema
          return if current.fields == schema.fields
          raise Error.new("Flight stream changed its schema")
        end
        @decoder = Arrow::IPC::MessageDecoder.new(schema, @pool)
        known = @known_schema
        @schema = known && known.fields == schema.fields ? known : schema
      end
    end

    # Sending half of a Flight data stream.
    #
    # Batches are encoded into one reused buffer, and sending waits for the receiver's
    # flow-control window. Dictionaries are sent before the first batch that uses them, and again
    # only when their values change. Not safe for concurrent use by several fibers, but
    # independent of the receiving half of the same call.
    class FlightDataWriter
      # Schema announced with `#begin`.
      getter schema : Arrow::Schema?

      @buffer : H2Grpc::NativeByteBuffer?
      @encoder : Arrow::IPC::MessageEncoder?
      @ipc_options : Arrow::IPC::WriteOptions

      # Room for everything in a message but the body, within the 2 GiB a buffer can hold.
      private MAX_BODY_BYTES = Int32::MAX - 16 * 1024 * 1024

      # :nodoc:
      def initialize(
        @out : H2Grpc::ConnectionWriter,
        @stream_id : UInt32,
        @pool : Arrow::MemoryPool,
        @compression : String?,
        @max_batch_bytes : Int32?,
        @descriptor : FlightDescriptor? = nil,
        @before_write : Proc(Nil)? = nil,
        @ipc_options : Arrow::IPC::WriteOptions = Arrow::IPC::WriteOptions.new,
      )
      end

      # Announces the schema of the batches that follow. Called by `#write` if necessary.
      #
      # `ipc_options` replaces the options of the client or server for this stream.
      def begin(schema : Arrow::Schema, ipc_options : Arrow::IPC::WriteOptions? = nil) : Nil
        raise Error.new("The schema of this Flight stream was already sent") if @schema
        @ipc_options = ipc_options if ipc_options
        send_schema(prepare(schema))
      end

      # :nodoc:
      #
      # Gets ready to encode batches of `schema`, and returns the message announcing it for the
      # caller to send. `header` is that message if already known.
      def prepare(schema : Arrow::Schema, header : Bytes? = nil) : Bytes
        encoder = Arrow::IPC::MessageEncoder.new(schema, @ipc_options, @pool)
        header ||= encoder.schema_message.header
        @encoder.try(&.close)
        @encoder = encoder
        @schema = schema
        header
      end

      private def send_schema(header : Bytes) : Nil
        @before_write.try(&.call)
        if descriptor = @descriptor
          @descriptor = nil
          message = FlightData.new(descriptor: descriptor, data_header: header).to_proto
          @out.write_grpc_message(@stream_id, message, compression: @compression)
        else
          @out.write_flight_data_message(@stream_id, header, Bytes.empty, compression: @compression)
        end
      end

      # :nodoc:
      #
      # Sends the descriptor in a message of its own.
      def send_descriptor : Nil
        return unless descriptor = @descriptor
        @descriptor = nil
        @out.write_grpc_message(@stream_id, FlightData.new(descriptor: descriptor).to_proto, compression: @compression)
      end

      # Sends `batch`, optionally with `app_metadata`. The caller keeps ownership of `batch`.
      #
      # A batch larger than `max_batch_bytes` is sent as several smaller ones; `app_metadata`
      # then accompanies the last of them.
      def write(batch : Arrow::RecordBatch, app_metadata : Bytes? = nil) : Nil
        self.begin(batch.schema) unless @schema
        metadata = app_metadata || Bytes.empty
        limit = @max_batch_bytes || MAX_BODY_BYTES
        if batch.row_count > 1 && (bytes = WireCodec.minimum_encoded_bytes(batch)) > limit
          write_split(batch, metadata, bytes, limit)
          return
        end

        too_large = encode(batch) do |messages|
          data = messages.pop
          begin
            messages.each { |message| send_message(message, Bytes.empty) }
            next data.body_length if data.body_length > limit && batch.row_count > 1
            send_message(data, metadata)
            0_i64
          ensure
            data.release
          end
        end
        # The dictionaries that its rows refer to have been sent already
        write_split(batch, metadata, too_large, limit) if too_large > 0
      end

      # :nodoc:
      #
      # Yields the messages for `batch`, the last of which is the record batch. They are released
      # after the block. If it raises or returns `false`, dictionaries among them count as not
      # sent.
      def encode(batch : Arrow::RecordBatch, & : Array(Arrow::IPC::Message) -> T) : T forall T
        schema = @schema || raise Error.new("The schema of this Flight stream was not sent yet")
        encoder = @encoder ||= Arrow::IPC::MessageEncoder.new(schema, @ipc_options, @pool)
        messages = encoder.encode(batch, @pool)
        with_dictionaries = messages.size > 1
        sent = false
        begin
          result = yield messages
          sent = result != false
          result
        ensure
          messages.each(&.release)
          forget_dictionaries if with_dictionaries && !sent
        end
      end

      # The next batch starts over with an encoder that knows of no dictionaries.
      private def forget_dictionaries : Nil
        @encoder.try(&.close)
        @encoder = nil
      end

      # :nodoc:
      #
      # Writes the body of `message` into `buffer` and returns it.
      def body_of(message : Arrow::IPC::Message, buffer : H2Grpc::NativeByteBuffer) : Bytes
        size = message.body_length
        return Bytes.empty if size == 0
        if size > MAX_BODY_BYTES
          raise H2Grpc::MessageTooLargeError.new("Arrow IPC #{message.kind} message of #{size} bytes exceeds the 2 GiB message limit")
        end
        buffer.clear
        body = buffer.writable_slice(size.to_i32)[0, size.to_i32]
        message.write_body_to(body)
        body
      end

      private def send_message(message : Arrow::IPC::Message, metadata : Bytes) : Nil
        body = body_of(message, @buffer ||= H2Grpc::BufferPool.checkout)
        @before_write.try(&.call)
        @out.write_flight_data_message(@stream_id, message.header, body, compression: @compression, app_metadata: metadata)
      end

      # Sends a message that carries only `app_metadata`.
      def write_metadata(app_metadata : Bytes) : Nil
        @before_write.try(&.call)
        if descriptor = @descriptor
          @descriptor = nil
          message = FlightData.new(descriptor: descriptor, app_metadata: app_metadata).to_proto
          @out.write_grpc_message(@stream_id, message, compression: @compression)
        else
          @out.write_flight_data_message(
            @stream_id, Bytes.empty, Bytes.empty, compression: @compression, app_metadata: app_metadata
          )
        end
      end

      # Sends the remaining messages of `stream`, taking ownership of its batches, then closes it.
      # `keep_going` is checked before each message.
      def write_all(stream : Arrow::BatchStream, &keep_going : -> Bool) : Nil
        # Not `each_batch` + `break`: Crystal (<= 1.22.3) runs enclosing `ensure` clauses
        # twice when a block passed to a virtual receiver breaks, double-freeing buffers.
        if stream.is_a?(FlightChunkStream)
          while keep_going.call && (chunk = stream.next_chunk)
            begin
              if batch = chunk.batch
                write(batch, chunk.app_metadata)
              elsif metadata = chunk.app_metadata
                write_metadata(metadata)
              end
            ensure
              chunk.release
            end
          end
        else
          while keep_going.call && (batch = stream.next_batch)
            begin
              write(batch)
            ensure
              batch.release
            end
          end
        end
      ensure
        stream.close
      end

      # :ditto:
      def write_all(stream : Arrow::BatchStream) : Nil
        write_all(stream) { true }
      end

      # :nodoc:
      #
      # Frees what is only needed while writing. A later `#write` sends its dictionaries again.
      def release_buffer : Nil
        forget_dictionaries
        if buffer = @buffer
          @buffer = nil
          H2Grpc::BufferPool.checkin(buffer)
        end
      end

      # Sends `batch`, which encodes to about `bytes` bytes, in pieces of about `limit` bytes.
      # Pieces that are still too large, because rows differ in size, are split further.
      private def write_split(batch : Arrow::RecordBatch, metadata : Bytes, bytes : Int64, limit : Int32) : Nil
        rows = batch.row_count
        pieces = Math.min(bytes // limit + 1, rows.to_i64)
        rows_per_piece = Math.max(rows // Math.max(pieces, 2_i64), 1_i64).to_i32
        offset = 0
        while offset < rows
          count = Math.min(rows_per_piece, rows - offset)
          piece = batch.slice(offset, count)
          begin
            offset += count
            write(piece, offset == rows ? metadata : nil)
          ensure
            piece.release
          end
        end
      end
    end
  end
end
