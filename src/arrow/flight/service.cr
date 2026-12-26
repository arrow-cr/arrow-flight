require "./flight_stream"

module Arrow
  module Flight
    # Optional mixin for `Arrow::BatchStream`s that carry a pre-encoded Arrow IPC
    # raw Flatbuffer `Message(Schema)` header (`FlightData.data_header`) so
    # repeated prepared statement executions avoid re-encoding the schema.
    module CachedFlightSchemaStream
      # Returns a pre-encoded raw Flatbuffer `Message(Schema)` byte slice for
      # `FlightData.data_header`, or `nil` to encode dynamically.
      abstract def cached_flight_schema_header : Bytes?

      # Returns `true` when this stream is bounded and safe to drain inline.
      def bounded_flight_stream? : Bool
        false
      end
    end

    # Optional mixin for `FlightService`s that can indicate when a `DoGet` ticket
    # targets a fast, bounded, in-memory prepared query.
    #
    # NOTE: This is only a hint. `FlightServer` runs every RPC on a worker fiber: a handler
    # running on the connection's frame reader could not observe the `WINDOW_UPDATE` and
    # `RST_STREAM` frames its own response may depend on.
    module FastInlineDoGetService
      # Returns `true` if `ticket_proto` targets a fast, bounded query.
      abstract def fast_inline_bounded_ticket?(ticket_proto : Bytes) : Bool
    end

    # Sends the `PutResult`s of a `DoPut` back to the client, at any time during the upload.
    class PutResultWriter
      # :nodoc:
      def initialize(@send : Proc(Bytes, Nil))
      end

      # Sends `result` to the client right away.
      def write(result : PutResult) : Nil
        @send.call(result.to_proto)
      end

      # Sends a `PutResult` carrying `app_metadata`.
      def write(app_metadata : Bytes) : Nil
        write(PutResult.new(app_metadata))
      end
    end

    # Server side of a `Handshake`: a bidirectional stream of opaque payloads.
    class HandshakeStream
      # :nodoc:
      def initialize(@receive : Proc(HandshakeRequest?), @send : Proc(Bytes, Nil))
      end

      # Waits for the client's next message, returning `nil` once it sent the last one.
      def read : HandshakeRequest?
        @receive.call
      end

      # Sends `payload` to the client.
      def write(payload : Bytes, protocol_version : UInt64 = 0_u64) : Nil
        @send.call(HandshakeResponse.new(protocol_version, payload).to_proto)
      end
    end

    # Extensible Arrow Flight service handler contract.
    #
    # Include this module in a service class and pass an instance to `FlightServer.new`.
    module FlightService
      # Returns `FlightInfo` (schema and endpoints) describing how to fetch `descriptor`.
      abstract def get_flight_info(descriptor : FlightDescriptor) : FlightInfo

      # Lists available flights matching `criteria`.
      abstract def list_flights(criteria : Criteria) : Array(FlightInfo)

      # Streams record batches for `ticket` back to the client. Return a `FlightChunkStream` to
      # send `app_metadata` along with them.
      abstract def do_get(ticket : Ticket) : Arrow::BatchStream

      # Receives a complete upload of record batches for `descriptor`.
      # Implementations take ownership of `batches` and must release them.
      #
      # The whole upload is held in memory, and refused if it exceeds `FlightServer#max_put_bytes`.
      # Override `#do_put_stream` instead to process batches as they arrive.
      def do_put(
        descriptor : FlightDescriptor,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
      ) : PutResult
        batches.each(&.release)
        raise UnsupportedError.new("DoPut is not supported by this service")
      end

      # Receives an upload while the client is still sending it.
      #
      # Batches are pulled from `reader`, which also provides the descriptor, the schema and
      # `app_metadata`. A client can only be ahead of `reader` by the flow-control window, so
      # memory use does not depend on the size of the upload. `results` may be written to at
      # any time. Returning before the end of the upload ends the call successfully.
      #
      # The default implementation collects all batches for `#do_put`.
      #
      # ```
      # def do_put_stream(reader : FlightDataReader, results : PutResultWriter) : Nil
      #   while chunk = reader.next_chunk
      #     chunk.batch.try { |batch| append(reader.descriptor, batch) }
      #     results.write("ok".to_slice)
      #   end
      # end
      # ```
      def do_put_stream(reader : FlightDataReader, results : PutResultWriter) : Nil
        descriptor = reader.descriptor
        schema = reader.schema
        batches = [] of Arrow::RecordBatch
        begin
          while batch = reader.next_batch
            batches << batch
            reader.check_collected
          end
        rescue ex
          batches.each(&.release)
          raise ex
        end
        results.write(do_put(descriptor, schema, batches))
      end

      # Exchanges data in both directions at once: `reader` receives what the client sends, and
      # `writer` sends to the client. Call `FlightDataWriter#begin` or `#write` to announce the
      # schema of the response, which is independent of the request's.
      #
      # ```
      # def do_exchange(reader : FlightDataReader, writer : FlightDataWriter) : Nil
      #   while chunk = reader.next_chunk
      #     chunk.batch.try { |batch| writer.write(batch, chunk.app_metadata) }
      #     chunk.release
      #   end
      # end
      # ```
      def do_exchange(reader : FlightDataReader, writer : FlightDataWriter) : Nil
        raise UnsupportedError.new("DoExchange is not supported by this service")
      end

      # Executes a custom server action and returns zero or more `ActionResult` payloads.
      abstract def do_action(action : Action) : Array(ActionResult)

      # Lists the action types supported by `#do_action` (defaults to none).
      def list_actions : Array(ActionType)
        [] of ActionType
      end

      # Returns the serialized Arrow IPC schema for `descriptor` (defaults to `get_flight_info`).
      def get_schema(descriptor : FlightDescriptor) : SchemaResult
        SchemaResult.new(get_flight_info(descriptor).schema_bytes)
      end

      # Starts the query of `descriptor`, or reports the progress of one started earlier.
      # Defaults to waiting for `#get_flight_info`.
      def poll_flight_info(descriptor : FlightDescriptor) : PollInfo
        PollInfo.new(get_flight_info(descriptor), progress: 1.0)
      end

      # Exchanges authentication payloads with the client. Response header fields can be set
      # through `RequestContext#response_headers`. Defaults to accepting without a payload.
      #
      # A `FlightServer` with an `authenticator` handles handshakes itself.
      def handshake(stream : HandshakeStream) : Nil
      end
    end
  end
end
