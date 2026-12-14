require "querious-proto"
require "./h2_grpc"
require "querious-engine"

module Querious
  module Flight
    # Official Apache Arrow Flight gRPC method paths.
    PATH_HANDSHAKE       = "/arrow.flight.protocol.FlightService/Handshake"
    PATH_GET_FLIGHT_INFO = "/arrow.flight.protocol.FlightService/GetFlightInfo"
    PATH_LIST_FLIGHTS    = "/arrow.flight.protocol.FlightService/ListFlights"
    PATH_DO_GET          = "/arrow.flight.protocol.FlightService/DoGet"
    PATH_DO_PUT          = "/arrow.flight.protocol.FlightService/DoPut"
    PATH_DO_ACTION       = "/arrow.flight.protocol.FlightService/DoAction"

    # Helper converting Querious schemas and batches to/from Flight wire payloads.
    module WireCodec
      extend self

      def encode_schema(schema : Columnar::Schema) : Bytes
        io = IO::Memory.new
        IOFormat::IpcCodec.write_schema(io, schema)
        io.to_slice
      end

      def decode_schema(bytes : Bytes) : Columnar::Schema
        IOFormat::IpcCodec.read_schema(IO::Memory.new(bytes, writable: false))
      end

      def encode_batch(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Bytes
        io = IO::Memory.new
        ColumnarSpillCodec.write_batch(io, batch, pool)
        io.to_slice
      end

      def decode_batch(bytes : Bytes, schema : Columnar::Schema, pool : Columnar::MemoryPool) : Columnar::RecordBatch
        ColumnarSpillCodec.read_batch(IO::Memory.new(bytes, writable: false), schema, pool) ||
          raise Error.new("Empty FlightData batch payload")
      end
    end

    # Extensible Arrow Flight service handler contract.
    module FlightService
      abstract def get_flight_info(descriptor : FlightDescriptor) : FlightInfo
      abstract def list_flights(criteria : Criteria) : Array(FlightInfo)
      abstract def do_get(ticket : Ticket) : RecordBatchStream
      abstract def do_put(
        descriptor : FlightDescriptor,
        schema : Columnar::Schema,
        batches : Array(Columnar::RecordBatch),
      ) : PutResult
      abstract def do_action(action : Action) : Array(ActionResult)
    end

    # Exposes any `Querious::Session` as an Arrow Flight SQL/Query service.
    #
    # - `GetFlightInfo(CMD: sql)` -> plans SQL, returns schema + executable `Ticket`
    # - `GetFlightInfo(PATH: [table])` -> returns table schema + scan `Ticket`
    # - `DoGet(ticket)` -> executes SQL/table scan and streams `RecordBatch`es live
    # - `DoPut(PATH: [table], batches)` -> registers ingested batches as a `MemoryTable`
    # - `ListFlights` -> lists all registered tables in the default schema
    # - `DoAction` -> built-in `"health"` & `"list_tables"` plus custom action blocks
    class QueriousFlightService
      include FlightService

      getter session : Session
      getter location_uri : String

      @actions = {} of String => Proc(Bytes, Array(ActionResult))
      @ingested_tables = [] of MemoryTable

      def initialize(@session : Session, @location_uri : String = "grpc://127.0.0.1:8815")
      end

      def register_action(type : String, &block : Bytes -> Array(ActionResult)) : Nil
        @actions[type] = block
      end

      def get_flight_info(descriptor : FlightDescriptor) : FlightInfo
        plan = plan_for_descriptor(descriptor)
        schema_bytes = WireCodec.encode_schema(plan.schema)
        ticket_bytes = if descriptor.type.cmd?
                         "sql:#{String.new(descriptor.cmd)}".to_slice
                       else
                         "table:#{descriptor.path.join(".")}".to_slice
                       end
        ep = FlightEndpoint.new(Ticket.new(ticket_bytes), [Location.new(@location_uri)])
        FlightInfo.new(schema_bytes, descriptor, [ep])
      end

      def list_flights(criteria : Criteria) : Array(FlightInfo)
        default_sch = @session.default_catalog.schema?(@session.default_schema_name)
        return [] of FlightInfo unless default_sch

        default_sch.table_names.sort!.map do |tname|
          desc = FlightDescriptor.for_path([tname])
          get_flight_info(desc)
        end
      end

      def do_get(ticket : Ticket) : RecordBatchStream
        raw = String.new(ticket.ticket)
        plan = if raw.starts_with?("sql:")
                 @session.sql(raw.lchop("sql:"))
               elsif raw.starts_with?("table:")
                 @session.table(raw.lchop("table:"))
               else
                 # Treat bare ticket text as SQL query
                 @session.sql(raw)
               end
        @session.execute_stream(plan)
      end

      def do_put(
        descriptor : FlightDescriptor,
        schema : Columnar::Schema,
        batches : Array(Columnar::RecordBatch),
      ) : PutResult
        table_name = descriptor.path.empty? ? "flight_put" : descriptor.path.join(".")
        total_rows = batches.sum(&.row_count).to_i64
        tbl = @session.register_batches(table_name, schema, batches)
        @ingested_tables << tbl
        PutResult.new("rows=#{total_rows}".to_slice)
      end

      def do_action(action : Action) : Array(ActionResult)
        if custom = @actions[action.type]?
          return custom.call(action.body)
        end

        case action.type
        when "health"
          [ActionResult.new("ok".to_slice)]
        when "list_tables"
          default_sch = @session.default_catalog.schema?(@session.default_schema_name)
          names = default_sch ? default_sch.table_names.sort! : [] of String
          names.map { |n| ActionResult.new(n.to_slice) }
        else
          raise UnsupportedError.new("Unknown Flight action: #{action.type.inspect}")
        end
      end

      # Releases all `MemoryTable`s ingested via `DoPut`.
      def release_ingested : Nil
        @ingested_tables.each(&.release)
        @ingested_tables.clear
      end

      private def plan_for_descriptor(descriptor : FlightDescriptor) : LogicalPlan
        case descriptor.type
        when .cmd?
          @session.sql(String.new(descriptor.cmd)).build
        when .path?
          @session.table(descriptor.path.join(".")).build
        else
          raise Error.new("FlightDescriptor must specify CMD or PATH")
        end
      end
    end

    # Multi-fiber HTTP/2 (h2c) gRPC Arrow Flight server.
    class FlightServer
      getter service : FlightService
      getter pool : Columnar::MemoryPool
      getter host : String
      getter port : Int32

      @server : TCPServer
      @running = Atomic(Bool).new(false)
      @exec_ctx : Fiber::ExecutionContext

      def initialize(
        @service : FlightService,
        @host : String = "127.0.0.1",
        port : Int32 = 0,
        @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        @exec_ctx : Fiber::ExecutionContext = Fiber::ExecutionContext.default,
      )
        @server = TCPServer.new(@host, port)
        @port = @server.local_address.port
      end

      def uri : String
        "grpc://#{@host}:#{@port}"
      end

      # Starts accepting client connections in a background fiber.
      def start : Nil
        return if @running.swap(true)
        @exec_ctx.spawn do
          while @running.get
            begin
              client = @server.accept?
              break unless client
              spawn_connection(client)
            rescue IO::Error
              break
            end
          end
        end
      end

      private def spawn_connection(socket : TCPSocket) : Nil
        @exec_ctx.spawn { handle_connection(socket) }
      end

      def stop : Nil
        return unless @running.swap(false)
        @server.close rescue nil
      end

      private def handle_connection(socket : TCPSocket) : Nil
        socket.tcp_nodelay = true
        begin
          # Read and validate HTTP/2 client connection preface
          preface = Bytes.new(H2Grpc::PREFACE.size)
          socket.read_fully(preface)
          return unless preface == H2Grpc::PREFACE

          # Send server SETTINGS
          H2Grpc.write_settings(socket)

          hpack_decoder = H2Grpc::Hpack::Decoder.new
          streams_path = {} of UInt32 => String
          streams_decoders = {} of UInt32 => H2Grpc::GrpcMessageDecoder
          streams_messages = {} of UInt32 => Array(Bytes)

          pending_hdr_stream : UInt32? = nil
          pending_hdr_end_stream = false
          pending_hdr_buf = IO::Memory.new

          while (frame = H2Grpc.read_frame(socket))
            case frame.type
            when H2Grpc::FRAME_SETTINGS
              H2Grpc.write_settings_ack(socket) unless frame.ack?
            when H2Grpc::FRAME_PING
              H2Grpc.write_frame(socket, H2Grpc::FRAME_PING, H2Grpc::FLAG_ACK, 0_u32, frame.payload) unless frame.ack?
            when H2Grpc::FRAME_GOAWAY
              break
            when H2Grpc::FRAME_WINDOW_UPDATE, H2Grpc::FRAME_PRIORITY
              # Flow control window already advertised; stream priority hints ignored
            when H2Grpc::FRAME_RST_STREAM
              streams_path.delete(frame.stream_id)
              streams_decoders.delete(frame.stream_id)
              streams_messages.delete(frame.stream_id)
              if pending_hdr_stream == frame.stream_id
                pending_hdr_stream = nil
                pending_hdr_end_stream = false
                pending_hdr_buf.clear
              end
            when H2Grpc::FRAME_HEADERS
              frag = H2Grpc.strip_headers_payload(frame)
              if frame.end_headers?
                headers = hpack_decoder.decode(frag)
                handle_decoded_headers(
                  socket,
                  frame.stream_id,
                  headers,
                  frame.end_stream?,
                  streams_path,
                  streams_decoders,
                  streams_messages
                )
              else
                pending_hdr_stream = frame.stream_id
                pending_hdr_end_stream = frame.end_stream?
                pending_hdr_buf.clear
                pending_hdr_buf.write(frag)
              end
            when H2Grpc::FRAME_CONTINUATION
              next unless pending_hdr_stream == frame.stream_id
              pending_hdr_buf.write(frame.payload)
              if frame.end_headers?
                headers = hpack_decoder.decode(pending_hdr_buf.to_slice)
                end_stream = pending_hdr_end_stream
                pending_hdr_stream = nil
                pending_hdr_end_stream = false
                pending_hdr_buf.clear
                handle_decoded_headers(
                  socket,
                  frame.stream_id,
                  headers,
                  end_stream,
                  streams_path,
                  streams_decoders,
                  streams_messages
                )
              end
            when H2Grpc::FRAME_DATA
              if frame.payload.size > 0
                H2Grpc.write_window_update(socket, 0_u32, frame.payload.size.to_u32)
                H2Grpc.write_window_update(socket, frame.stream_id, frame.payload.size.to_u32)
              end
              if dec = streams_decoders[frame.stream_id]?
                data = H2Grpc.strip_data_payload(frame)
                dec.push(data)
                msgs = streams_messages[frame.stream_id]
                dec.each_message { |m| msgs << m }
              end
              if frame.end_stream?
                path = streams_path.delete(frame.stream_id) || ""
                streams_decoders.delete(frame.stream_id)
                msgs = streams_messages.delete(frame.stream_id) || [] of Bytes
                dispatch_rpc(socket, frame.stream_id, path, msgs)
              end
            end
          end
        rescue IO::Error
          # Client disconnected
        ensure
          socket.close rescue nil
        end
      end

      private def handle_decoded_headers(
        socket : TCPSocket,
        stream_id : UInt32,
        headers : Hash(String, String),
        end_stream : Bool,
        streams_path : Hash(UInt32, String),
        streams_decoders : Hash(UInt32, H2Grpc::GrpcMessageDecoder),
        streams_messages : Hash(UInt32, Array(Bytes)),
      ) : Nil
        if path = headers[":path"]?
          gzip = (headers["grpc-encoding"]? == "gzip")
          streams_path[stream_id] = path
          streams_decoders[stream_id] = H2Grpc::GrpcMessageDecoder.new(gzip: gzip)
          streams_messages[stream_id] = [] of Bytes
        end
        if end_stream
          path = streams_path.delete(stream_id) || ""
          streams_decoders.delete(stream_id)
          msgs = streams_messages.delete(stream_id) || [] of Bytes
          dispatch_rpc(socket, stream_id, path, msgs)
        end
      end

      private def dispatch_rpc(
        socket : TCPSocket,
        stream_id : UInt32,
        path : String,
        req_messages : Array(Bytes),
      ) : Nil
        # Send HTTP/2 200 gRPC response headers
        resp_hdrs = H2Grpc::Hpack.encode_headers([
          {":status", "200"},
          {"content-type", "application/grpc"},
        ])
        H2Grpc.write_frame(socket, H2Grpc::FRAME_HEADERS, H2Grpc::FLAG_END_HEADERS, stream_id, resp_hdrs)

        begin
          case path
          when PATH_HANDSHAKE
            # Return empty response stream + grpc-status: 0
          when PATH_GET_FLIGHT_INFO
            desc = FlightDescriptor.from_proto(req_messages[0])
            info = @service.get_flight_info(desc)
            H2Grpc.write_grpc_message(socket, stream_id, info.to_proto)
          when PATH_LIST_FLIGHTS
            criteria = req_messages.empty? ? Criteria.new : Criteria.from_proto(req_messages[0])
            @service.list_flights(criteria).each do |info|
              H2Grpc.write_grpc_message(socket, stream_id, info.to_proto)
            end
          when PATH_DO_GET
            ticket = Ticket.from_proto(req_messages[0])
            stream = @service.do_get(ticket)
            # First FlightData carries schema in data_header
            schema_fd = FlightData.new(data_header: WireCodec.encode_schema(stream.schema))
            H2Grpc.write_grpc_message(socket, stream_id, schema_fd.to_proto)
            stream.each_batch do |batch|
              begin
                body = WireCodec.encode_batch(batch, @pool)
                H2Grpc.write_grpc_message(socket, stream_id, FlightData.new(data_body: body).to_proto)
              ensure
                batch.release
              end
            end
          when PATH_DO_PUT
            raise Error.new("DoPut requires at least a schema FlightData message") if req_messages.empty?
            first = FlightData.from_proto(req_messages[0])
            desc = first.descriptor || FlightDescriptor.new
            schema = WireCodec.decode_schema(first.data_header)
            batches = [] of Columnar::RecordBatch
            begin
              (1...req_messages.size).each do |i|
                fd = FlightData.from_proto(req_messages[i])
                next if fd.data_body.empty?
                batches << WireCodec.decode_batch(fd.data_body, schema, @pool)
              end
              res = @service.do_put(desc, schema, batches)
              H2Grpc.write_grpc_message(socket, stream_id, res.to_proto)
            rescue ex
              batches.each(&.release)
              raise ex
            end
          when PATH_DO_ACTION
            action = Action.from_proto(req_messages[0])
            @service.do_action(action).each do |res|
              H2Grpc.write_grpc_message(socket, stream_id, res.to_proto)
            end
          else
            raise UnsupportedError.new("Unknown Flight RPC path: #{path.inspect}")
          end

          send_trailers(socket, stream_id, "0", "")
        rescue ex
          send_trailers(socket, stream_id, "13", ex.message || ex.class.name)
        end
      end

      private def send_trailers(socket : TCPSocket, stream_id : UInt32, status : String, message : String) : Nil
        hdrs = [{"grpc-status", status}]
        hdrs << {"grpc-message", message} unless message.empty?
        encoded = H2Grpc::Hpack.encode_headers(hdrs)
        H2Grpc.write_frame(
          socket,
          H2Grpc::FRAME_HEADERS,
          H2Grpc::FLAG_END_HEADERS | H2Grpc::FLAG_END_STREAM,
          stream_id,
          encoded
        )
      end
    end

    # HTTP/2 (h2c) gRPC Arrow Flight client.
    class FlightClient
      @socket : TCPSocket
      @next_stream_id : UInt32 = 1_u32
      @mutex = Mutex.new
      @hpack_decoder = H2Grpc::Hpack::Decoder.new

      def self.connect(host : String, port : Int32) : FlightClient
        new(TCPSocket.new(host, port))
      end

      def initialize(@socket : TCPSocket)
        @socket.tcp_nodelay = true
        @socket.write(H2Grpc::PREFACE)
        H2Grpc.write_settings(@socket)
        @socket.flush
      end

      def get_flight_info(descriptor : FlightDescriptor) : FlightInfo
        msgs = unary_or_server_stream(PATH_GET_FLIGHT_INFO, [descriptor.to_proto])
        FlightInfo.from_proto(msgs[0])
      end

      def list_flights(criteria : Criteria = Criteria.new) : Array(FlightInfo)
        msgs = unary_or_server_stream(PATH_LIST_FLIGHTS, [criteria.to_proto])
        msgs.map { |b| FlightInfo.from_proto(b) }
      end

      def do_action(action : Action) : Array(ActionResult)
        msgs = unary_or_server_stream(PATH_DO_ACTION, [action.to_proto])
        msgs.map { |b| ActionResult.from_proto(b) }
      end

      # Executes `DoGet` and returns a streaming `RecordBatchStream` decoding
      # batches into `pool`.
      def do_get(
        ticket : Ticket,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : RecordBatchStream
        msgs = unary_or_server_stream(PATH_DO_GET, [ticket.to_proto])
        raise Error.new("DoGet returned no schema FlightData") if msgs.empty?

        first = FlightData.from_proto(msgs[0])
        schema = WireCodec.decode_schema(first.data_header)
        FlightClientStream.new(schema, msgs[1..], pool)
      end

      # Streams batches from `stream` to the server via `DoPut`, releasing each
      # local batch as soon as it is transmitted.
      def do_put(
        descriptor : FlightDescriptor,
        stream : RecordBatchStream,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Array(PutResult)
        payloads = [] of Bytes
        schema_fd = FlightData.new(
          descriptor: descriptor,
          data_header: WireCodec.encode_schema(stream.schema)
        )
        payloads << schema_fd.to_proto

        stream.each_batch do |batch|
          begin
            body = WireCodec.encode_batch(batch, pool)
            payloads << FlightData.new(data_body: body).to_proto
          ensure
            batch.release
          end
        end

        resp = unary_or_server_stream(PATH_DO_PUT, payloads)
        resp.map { |b| PutResult.from_proto(b) }
      end

      def close : Nil
        @socket.close rescue nil
      end

      private def unary_or_server_stream(path : String, req_protos : Array(Bytes)) : Array(Bytes)
        @mutex.synchronize do
          sid = @next_stream_id
          @next_stream_id += 2_u32

          hdrs = H2Grpc::Hpack.encode_headers([
            {":method", "POST"},
            {":scheme", "http"},
            {":path", path},
            {"content-type", "application/grpc"},
            {"te", "trailers"},
          ])
          H2Grpc.write_frame(@socket, H2Grpc::FRAME_HEADERS, H2Grpc::FLAG_END_HEADERS, sid, hdrs)

          if req_protos.empty?
            H2Grpc.write_frame(@socket, H2Grpc::FRAME_DATA, H2Grpc::FLAG_END_STREAM, sid, Bytes.empty)
          else
            req_protos.each_with_index do |proto, idx|
              is_last = (idx == req_protos.size - 1)
              H2Grpc.write_grpc_message(@socket, sid, proto, end_stream: is_last)
            end
          end

          decoder = H2Grpc::GrpcMessageDecoder.new
          responses = [] of Bytes
          grpc_status = "0"
          grpc_message = ""
          pending_hdr_stream : UInt32? = nil
          pending_hdr_end_stream = false
          pending_hdr_buf = IO::Memory.new

          loop do
            frame = H2Grpc.read_frame(@socket) || raise Error.new("Flight server closed connection unexpectedly")
            case frame.type
            when H2Grpc::FRAME_SETTINGS
              H2Grpc.write_settings_ack(@socket) unless frame.ack?
            when H2Grpc::FRAME_PING
              H2Grpc.write_frame(@socket, H2Grpc::FRAME_PING, H2Grpc::FLAG_ACK, 0_u32, frame.payload) unless frame.ack?
            when H2Grpc::FRAME_WINDOW_UPDATE, H2Grpc::FRAME_PRIORITY
              # ignored
            when H2Grpc::FRAME_HEADERS
              frag = H2Grpc.strip_headers_payload(frame)
              if frame.end_headers?
                decoded_hdrs = @hpack_decoder.decode(frag)
                if frame.stream_id == sid
                  decoder.gzip = true if decoded_hdrs["grpc-encoding"]? == "gzip"
                  if st = decoded_hdrs["grpc-status"]?
                    grpc_status = st
                  end
                  if msg = decoded_hdrs["grpc-message"]?
                    grpc_message = msg
                  end
                  break if frame.end_stream?
                end
              else
                pending_hdr_stream = frame.stream_id
                pending_hdr_end_stream = frame.end_stream?
                pending_hdr_buf.clear
                pending_hdr_buf.write(frag)
              end
            when H2Grpc::FRAME_CONTINUATION
              next unless pending_hdr_stream == frame.stream_id
              pending_hdr_buf.write(frame.payload)
              if frame.end_headers?
                decoded_hdrs = @hpack_decoder.decode(pending_hdr_buf.to_slice)
                end_stream = pending_hdr_end_stream
                pending_hdr_stream = nil
                pending_hdr_end_stream = false
                pending_hdr_buf.clear
                if frame.stream_id == sid
                  decoder.gzip = true if decoded_hdrs["grpc-encoding"]? == "gzip"
                  if st = decoded_hdrs["grpc-status"]?
                    grpc_status = st
                  end
                  if msg = decoded_hdrs["grpc-message"]?
                    grpc_message = msg
                  end
                  break if end_stream
                end
              end
            when H2Grpc::FRAME_DATA
              next unless frame.stream_id == sid
              if frame.payload.size > 0
                H2Grpc.write_window_update(@socket, 0_u32, frame.payload.size.to_u32)
                H2Grpc.write_window_update(@socket, sid, frame.payload.size.to_u32)
                data = H2Grpc.strip_data_payload(frame)
                decoder.push(data)
                decoder.each_message { |m| responses << m }
              end
              break if frame.end_stream?
            end
          end

          unless grpc_status == "0"
            raise Error.new("Flight RPC #{path} failed (grpc-status=#{grpc_status}): #{grpc_message}")
          end

          responses
        end
      end

      private class FlightClientStream < RecordBatchStream
        getter schema : Columnar::Schema

        @frames : Array(Bytes)
        @pool : Columnar::MemoryPool
        @index = 0
        @wm_sent = false
        @closed = false

        def initialize(@schema, @frames, @pool)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed

          while @index < @frames.size
            fd = FlightData.from_proto(@frames[@index])
            @index += 1
            next if fd.data_body.empty?
            return WireCodec.decode_batch(fd.data_body, @schema, @pool)
          end

          unless @wm_sent
            @wm_sent = true
            return Watermark::MAX
          end

          @closed = true
          EndOfStream.new
        end

        def close : Nil
          @closed = true
        end
      end
    end
  end
end
