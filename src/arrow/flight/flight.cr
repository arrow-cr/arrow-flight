require "openssl"
require "sync"
require "arrow-array"
require "arrow-ipc"
require "./protobuf"
require "./h2_grpc"
require "./inbound_stream"
require "./flight_stream"
require "./tls_transport"
require "./service"
require "./authenticator"
require "./server"
require "./client"
require "./client_pool"
require "./endpoint_client"

# Apache Arrow columnar data platform for Crystal.
module Arrow
  # Pure-Crystal Apache Arrow Flight RPC server, multiplexed HTTP/2 gRPC client,
  # connection pool, and `Flight.proto` wire codec.
  #
  # ```
  # require "arrow-flight"
  #
  # client = Arrow::Flight::FlightClient.connect("127.0.0.1", 8815)
  # begin
  #   info = client.get_flight_info(Arrow::Flight::FlightDescriptor.for_path(["sales"]))
  #   stream = client.do_get(info.endpoints[0].ticket)
  #   begin
  #     stream.each_batch { |batch| batch.release }
  #   ensure
  #     stream.close
  #   end
  # ensure
  #   client.close
  # end
  # ```
  module Flight
    # Official Apache Arrow Flight gRPC method path for `Handshake`.
    PATH_HANDSHAKE = "/arrow.flight.protocol.FlightService/Handshake"
    # Official Apache Arrow Flight gRPC method path for `GetFlightInfo`.
    PATH_GET_FLIGHT_INFO = "/arrow.flight.protocol.FlightService/GetFlightInfo"
    # Official Apache Arrow Flight gRPC method path for `GetSchema`.
    PATH_GET_SCHEMA = "/arrow.flight.protocol.FlightService/GetSchema"
    # Official Apache Arrow Flight gRPC method path for `ListFlights`.
    PATH_LIST_FLIGHTS = "/arrow.flight.protocol.FlightService/ListFlights"
    # Official Apache Arrow Flight gRPC method path for `DoGet`.
    PATH_DO_GET = "/arrow.flight.protocol.FlightService/DoGet"
    # Official Apache Arrow Flight gRPC method path for `DoPut`.
    PATH_DO_PUT = "/arrow.flight.protocol.FlightService/DoPut"
    # Official Apache Arrow Flight gRPC method path for `DoExchange`.
    PATH_DO_EXCHANGE = "/arrow.flight.protocol.FlightService/DoExchange"
    # Official Apache Arrow Flight gRPC method path for `PollFlightInfo`.
    PATH_POLL_FLIGHT_INFO = "/arrow.flight.protocol.FlightService/PollFlightInfo"
    # Official Apache Arrow Flight gRPC method path for `DoAction`.
    PATH_DO_ACTION = "/arrow.flight.protocol.FlightService/DoAction"
    # Official Apache Arrow Flight gRPC method path for `ListActions`.
    PATH_LIST_ACTIONS = "/arrow.flight.protocol.FlightService/ListActions"

    # Raised when a Flight RPC completes with a non-OK gRPC status.
    #
    # ```
    # begin
    #   client.get_flight_info(descriptor)
    # rescue ex : Arrow::Flight::RpcError
    #   puts "gRPC status #{ex.code}: #{ex.details}"
    # end
    # ```
    class RpcError < Error
      # Numeric gRPC status code (e.g. `5` NOT_FOUND, `12` UNIMPLEMENTED, `16` UNAUTHENTICATED).
      getter code : Int32
      # Decoded `grpc-message` text sent by the server.
      getter details : String

      # Creates an `RpcError` for RPC `path` with gRPC status `code` and message `details`.
      def initialize(path : String, @code : Int32, @details : String)
        super("Flight RPC #{path} failed (grpc-status=#{@code}): #{@details}")
      end
    end

    # Authenticated caller context returned by `FlightServer`'s `auth_context_handler`.
    #
    # ```
    # if auth = Arrow::Flight::AuthContext.current
    #   puts "Caller: #{auth.principal} (roles=#{auth.roles})"
    # end
    # ```
    struct AuthContext
      # Authenticated principal identifier (username, subject, or API key ID).
      getter principal : String
      # Optional tenant identifier associated with the caller.
      getter tenant_id : String?
      # Role names granted to the caller.
      getter roles : Array(String)
      # Arbitrary string metadata attached by the auth handler.
      getter metadata : Hash(String, String)

      # Creates an `AuthContext` for `principal` with optional `tenant_id`, `roles`, and `metadata`.
      def initialize(
        @principal : String,
        @tenant_id : String? = nil,
        @roles : Array(String) = [] of String,
        @metadata : Hash(String, String) = {} of String => String,
      )
      end

      # Returns the `AuthContext` bound to the current RPC fiber, or `nil` if unauthenticated.
      def self.current : AuthContext?
        RequestContext.current.try(&.auth)
      end
    end

    # Per-RPC fiber-local request context carrying HTTP/2 headers, optional
    # `AuthContext`, and a cooperative `CancellationToken` tied to `RST_STREAM`.
    #
    # ```
    # if ctx = Arrow::Flight::RequestContext.current
    #   ctx.cancellation.check!
    #   puts ctx.tenant_id
    # end
    # ```
    class RequestContext
      # Lowercase HTTP/2 request headers received for this RPC.
      getter headers : Hash(String, String)
      # Authenticated caller context, if an auth handler populated one.
      getter auth : AuthContext?
      # Cooperative cancellation token triggered when the client resets the stream.
      getter cancellation : CancellationToken

      @@mutex = Sync::RWLock.new
      @@by_fiber = {} of UInt64 => RequestContext

      # Address of the client, if known (e.g. `"127.0.0.1:50412"`).
      getter peer : String?
      # Certificate the client presented over mutual TLS, if any. It was verified only if the
      # server's TLS context verifies peers.
      getter peer_certificate : OpenSSL::X509::Certificate?
      # Header fields to send with the response, e.g. a session token. They must be set before
      # the first message is sent.
      getter response_headers = {} of String => String
      # How the batches of the response are encoded: body compression, and whether and how
      # dictionaries are sent. Starts as `FlightServer#ipc_options`. `FlightService#do_get` may
      # choose something else before it returns; `FlightService#do_exchange` passes it to
      # `FlightDataWriter#begin`.
      property ipc_options : Arrow::IPC::WriteOptions

      # Creates a `RequestContext` with request `headers`, optional `auth`, and `cancellation` token.
      def initialize(
        @headers : Hash(String, String) = {} of String => String,
        @auth : AuthContext? = nil,
        @cancellation : CancellationToken = CancellationToken.new,
        @peer : String? = nil,
        @peer_certificate : OpenSSL::X509::Certificate? = nil,
        @ipc_options : Arrow::IPC::WriteOptions = Arrow::IPC::WriteOptions.new,
      )
      end

      # Leaves out the values of header fields, which contain credentials.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << " peer=" << @peer.inspect << " headers=" << @headers.keys << '>'
      end

      # :ditto:
      def pretty_print(pp : PrettyPrint) : Nil
        pp.text(inspect)
      end

      # Returns the tenant ID from `#auth`, falling back to the `x-tenant-id` header.
      def tenant_id : String?
        @auth.try(&.tenant_id) || @headers["x-tenant-id"]?
      end

      # Returns the `RequestContext` bound to the current fiber, or `nil` outside an RPC.
      def self.current : RequestContext?
        fid = Fiber.current.object_id
        @@mutex.read { @@by_fiber[fid]? }
      end

      # Binds `ctx` as the current fiber's `RequestContext` for the duration of the block.
      def self.with_current(ctx : RequestContext, &)
        fid = Fiber.current.object_id
        prev = @@mutex.write do
          old = @@by_fiber[fid]?
          @@by_fiber[fid] = ctx
          old
        end
        begin
          yield
        ensure
          @@mutex.write do
            if prev
              @@by_fiber[fid] = prev
            else
              @@by_fiber.delete(fid)
            end
          end
        end
      end
    end

    # Helper converting Arrow schemas and batches to/from official Apache
    # Arrow Flight IPC v5 Flatbuffers wire payloads.
    module WireCodec
      extend self

      # Encodes `schema` as an encapsulated Apache Arrow IPC v5 Schema message:
      # `[0xFF, 0xFF, 0xFF, 0xFF]` + `uint32_le(padded_len)` + 8-byte-aligned
      # Flatbuffer `Message(Schema)`.
      #
      # Used for `FlightInfo.schema`, `ActionCreatePreparedStatementResult`
      # (`dataset_schema` / `parameter_schema`), and `CommandGetTables`
      # `table_schema` column values.
      #
      # Dictionary-encoded fields are described as such, unless `options` disable them. Within
      # an RPC handler `options` default to `RequestContext#ipc_options`, so the schema matches
      # the stream the server will send.
      def encode_schema(schema : Arrow::Schema, options : Arrow::IPC::WriteOptions? = nil) : Bytes
        if options.nil? && dictionaries?(schema)
          options = RequestContext.current.try(&.ipc_options)
        end
        Arrow::IPC.encode_schema_message(schema, options || Arrow::IPC::WriteOptions.new)
      end

      # Encodes `schema` as a raw Flatbuffer `Message(Schema)` (without
      # continuation marker or length prefix) for `FlightData.data_header`.
      #
      # By default describes dictionary-encoded fields as plain ones, to match
      # `#encode_flight_batch`.
      def encode_flight_schema_header(
        schema : Arrow::Schema,
        options : Arrow::IPC::WriteOptions = Arrow::IPC::WriteOptions.new(dictionaries: false),
      ) : Bytes
        Arrow::IPC.encode_schema_flatbuffer(schema, options)
      end

      # Returns `true` if a field of `schema` is dictionary-encoded, at any depth.
      def dictionaries?(schema : Arrow::Schema) : Bool
        schema.fields.any? { |field| dictionaries?(field.data_type) }
      end

      private def dictionaries?(type : Arrow::DataType) : Bool
        type.dictionary? || type.child_types.try(&.any? { |child| dictionaries?(child) }) || false
      end

      # Decodes a schema from any supported Arrow IPC wire format:
      # - Standard Arrow IPC v5 encapsulated Schema (`0xFFFFFFFF` + len + FB)
      # - Legacy Arrow IPC v4 encapsulated Schema (`len` + FB)
      # - Raw Flatbuffer `Message(Schema)` (`FlightData.data_header`)
      def decode_schema(bytes : Bytes) : Arrow::Schema
        Arrow::IPC.decode_schema_message(bytes)
      rescue ex : FlatBuffers::Error
        raise Error.new("Malformed Arrow IPC schema: #{ex.message}", cause: ex)
      end

      # Encodes `batch` into `{data_header, data_body}` for a standard Apache
      # Arrow Flight `FlightData` message:
      # - `data_header`: raw Flatbuffer `Message(RecordBatch)` (`bodyLength == data_body.size`)
      # - `data_body`: concatenated 8-byte-aligned Arrow IPC buffers
      #
      # Dictionary-encoded columns are written as plain ones; `FlightDataWriter` keeps them.
      def encode_flight_batch(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : {Bytes, Bytes}
        Arrow::IPC.encode_record_batch_parts(batch, pool)
      end

      # Decodes a `RecordBatch` from `FlightData.{data_header, data_body}`.
      def decode_flight_batch(
        header : Bytes,
        body : Bytes,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        if header.empty?
          raise Error.new("Empty FlightData RecordBatch header")
        end
        Arrow::IPC.decode_record_batch_parts(header, body, schema, pool)
      rescue ex : FlatBuffers::Error
        raise Error.new("Malformed Arrow IPC record batch: #{ex.message}", cause: ex)
      end

      # Returns `true` if `header` is a `RecordBatch` message.
      def record_batch_header?(header : Bytes) : Bool
        message_type(header) == Arrow::IPC::MESSAGE_HEADER_RECORD_BATCH
      end

      # :nodoc:
      #
      # Returns the type of the IPC message `header`, one of `Arrow::IPC::MESSAGE_HEADER_*`.
      def message_type(header : Bytes) : UInt8
        Arrow::IPC.message_header_type(header) || raise Error.new("Malformed FlightData.data_header")
      end

      # :nodoc:
      #
      # Size of the buffers of a record batch or dictionary message once decompressed, as claimed
      # by the message itself.
      def uncompressed_bytes(header : Bytes, body : Bytes) : Int64
        table = Arrow::IPC::WireCodec.unwrap_message_table(header)
        batch = table.get_table(2)
        if table.get_u8(1, 0_u8) == Arrow::IPC::MESSAGE_HEADER_DICTIONARY_BATCH
          batch = batch.try(&.get_table(1))
        end
        return body.size.to_i64 unless batch && batch.get_table(3)
        position, count = batch.vector_info(2, elem_size: 16) || {0, 0}
        total = 0_i64
        count.times do |i|
          offset = batch.read_i64(position + i * 16)
          length = batch.read_i64(position + i * 16 + 8)
          next if length == 0
          unless offset >= 0 && length >= 8 && offset <= body.size - 8 && length <= body.size - offset
            raise Error.new("Arrow IPC buffer lies outside the FlightData body")
          end
          claimed = IO::ByteFormat::LittleEndian.decode(Int64, body[offset.to_i32, 8])
          claimed = length - 8 if claimed == -1
          raise Error.new("Invalid uncompressed length #{claimed} in Arrow IPC body") if claimed < 0
          total = total > Int64::MAX - claimed ? Int64::MAX : total + claimed
        end
        total
      rescue ex : FlatBuffers::Error | IndexError | OverflowError
        raise Error.new("Malformed Arrow IPC message: #{ex.message}", cause: ex)
      end

      # :nodoc:
      #
      # Returns the id of a dictionary message, and whether it adds to the values sent before.
      def dictionary_info(header : Bytes) : {Int64, Bool}
        table = Arrow::IPC::WireCodec.unwrap_message_table(header).get_table(2)
        raise Error.new("Malformed Arrow IPC dictionary message") unless table
        {table.get_i64(0, 0_i64), table.get_bool(2, false)}
      rescue ex : FlatBuffers::Error | IndexError | OverflowError
        raise Error.new("Malformed Arrow IPC dictionary message: #{ex.message}", cause: ex)
      end

      # Encodes `batch` into `{data_header, data_body}` directly inside `buf`
      # (off-GC `NativeByteBuffer`) via `Arrow::IPC::WireCodec.write_record_batch`,
      # eliminating per-batch GC `Bytes.new` body allocations.
      # The returned slices alias `buf` and remain valid only while `buf` is owned.
      def encode_flight_batch_into(
        buf : H2Grpc::NativeByteBuffer,
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool,
      ) : {Bytes, Bytes}
        buf.clear
        meta_total, body_len = Arrow::IPC::WireCodec.write_record_batch(buf, batch, pool)
        raw = buf.to_slice
        header = meta_total > 8 ? raw[8, meta_total - 8] : Bytes.empty
        body = body_len > 0_i64 ? raw[meta_total, body_len.to_i32] : Bytes.empty
        {header, body}
      end

      # Encodes `batch` into a pooled off-GC buffer, yields `{data_header, data_body}`,
      # and returns the buffer to `H2Grpc::BufferPool` in `ensure`.
      def with_encoded_flight_batch(
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool,
        & : Bytes, Bytes -> T
      ) : T forall T
        H2Grpc::BufferPool.with_buffer do |buf|
          header, body = encode_flight_batch_into(buf, batch, pool)
          yield header, body
        end
      end

      # :nodoc:
      #
      # Fields of a `FlightData` message; the slices alias the message.
      struct FlightDataView
        getter descriptor : FlightDescriptor?
        getter header : Bytes
        getter app_metadata : Bytes
        getter body : Bytes

        def initialize(@descriptor : FlightDescriptor?, @header : Bytes, @app_metadata : Bytes, @body : Bytes)
        end
      end

      # :nodoc:
      #
      # Parses a `FlightData` message without copying its payload.
      def parse_flight_data(bytes : Bytes) : FlightDataView
        descriptor : FlightDescriptor? = nil
        header = Bytes.empty
        metadata = Bytes.empty
        body = Bytes.empty
        reader = Protobuf::SliceReader.new(bytes)
        reader.each_field do |field, wire_type|
          case wire_type == Protobuf::WIRE_LEN ? field : 0
          when    1 then descriptor = FlightDescriptor.from_reader(reader.read_sub_reader)
          when    2 then header = reader.read_slice
          when    3 then metadata = reader.read_slice
          when 1000 then body = reader.read_slice
          else           reader.skip(wire_type)
          end
        end
        FlightDataView.new(descriptor, header, metadata, body)
      end

      # Returns the `{data_header, data_body}` slices of a `FlightData` message, aliasing `bytes`.
      def parse_flight_data_slices(bytes : Bytes) : {Bytes, Bytes}
        data = parse_flight_data(bytes)
        {data.header, data.body}
      end

      # :nodoc:
      #
      # Lower bound of the uncompressed encoded size of `batch`: its buffers without validity
      # bitmaps and dictionary values, and without strings unless there may be many of them.
      def minimum_encoded_bytes(batch : Arrow::RecordBatch) : Int64
        return 0_i64 if batch.filtered? # The columns still have the rows that will be dropped
        batch.columns.sum(0_i64) { |column| minimum_encoded_bytes(column) }
      end

      # Strings are only measured when a column could hold more than this.
      private LARGE_STRINGS = 16_i64 * 1024 * 1024

      private def minimum_encoded_bytes(column : Arrow::ColumnArray) : Int64
        rows = column.length.to_i64
        case column
        when Arrow::DictionaryArray
          rows
        when Arrow::ConstantArray, Arrow::NullColumnArray
          0_i64
        when Arrow::BooleanArray
          rows // 8
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          bytes = rows * 4
          if rows * 12 + column.data_buffers.sum(0_i64, &.byte_length) > LARGE_STRINGS
            views = column.views_ptr
            column.length.times { |i| bytes += views[i].length unless column.null?(i) }
          end
          bytes
        when Arrow::ListArray
          rows * 4 + minimum_child_bytes(column.values, list_length(column.offsets_ptr, column.length))
        when Arrow::MapArray
          rows * 4 + minimum_child_bytes(column.entries, list_length(column.offsets_ptr, column.length))
        when Arrow::ListViewArray
          rows * 8
        when Arrow::FixedSizeListArray
          minimum_child_bytes(column.values, column.length * column.list_size)
        when Arrow::StructArray
          column.children.sum(0_i64) { |child| minimum_encoded_bytes(child) }
        when Arrow::UnionArray
          if column.mode.sparse?
            rows + column.children.sum(0_i64) { |child| minimum_child_bytes(child, column.length) }
          else
            rows * 5
          end
        when Arrow::RunEndEncodedArray
          0_i64
        else
          rows * (column.data_type.primitive_byte_width || column.data_type.fixed_size || 0)
        end
      ensure
        Arrow.keep_alive(column)
      end

      private def list_length(offsets : Pointer(Int32), rows : Int32) : Int32
        offsets[rows] - offsets[0]
      end

      # Bytes for `rows` rows of a child that may have more, assuming that they are alike.
      private def minimum_child_bytes(child : Arrow::ColumnArray, rows : Int32) : Int64
        return 0_i64 if rows <= 0 || child.length == 0
        bytes = minimum_encoded_bytes(child)
        rows == child.length ? bytes : (bytes.to_f * rows / child.length).to_i64
      end
    end
  end
end
