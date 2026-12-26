require "sync"
require "./h2_grpc"

module Arrow
  module Flight
    module H2Grpc
      # :nodoc:
      #
      # When a connection last received bytes and whether a frame is half read. Written by the
      # reading fiber, read by whoever enforces timeouts.
      class ConnectionActivity
        @epoch : Time::Instant = Time.instant
        @last_rx = Atomic(Int64).new(0_i64)
        @reading_frame = Atomic(Bool).new(false)

        def touch : Nil
          @last_rx.set(now)
        end

        def begin_frame : Nil
          touch
          @reading_frame.set(true)
        end

        def end_frame : Nil
          @reading_frame.set(false)
        end

        def reading_frame? : Bool
          @reading_frame.get
        end

        # Time since the last received byte.
        def silence : Time::Span
          (now - @last_rx.get).nanoseconds
        end

        private def now : Int64
          (Time.instant - @epoch).total_nanoseconds.to_i64
        end
      end

      # :nodoc:
      #
      # Bounds the message bytes one connection keeps in memory and issues the connection-level
      # WINDOW_UPDATEs.
      #
      # Complete messages waiting for their consumer hold back the connection window once they
      # exceed the limit: the consumer will drain them. Incomplete messages cannot be drained by
      # anyone, so exceeding the limit with those fails the stream that did.
      class ReceiveBudget
        @mutex = Sync::Mutex.new
        @queued = 0_i64
        @partial = 0_i64
        @dictionaries = 0_i64
        @unacked = 0_u32
        @threshold : UInt32

        # What the peer may still send.
        @window : Int64

        def initialize(initial_window : UInt32, @limit : Int64?, @grant : Proc(UInt32, Nil))
          @threshold = Math.max(1_u32, initial_window // 2_u32)
          # The connection window starts at this size and is only ever enlarged
          @window = Math.max(RFC_INITIAL_WINDOW_SIZE, initial_window.to_i64)
        end

        # Accounts for a DATA frame of `bytes` (padding included).
        def on_data_frame(bytes : UInt32) : Nil
          return if bytes == 0
          due = @mutex.synchronize do
            @window -= bytes
            raise FlowControlError.new("The peer exceeded the connection's flow-control window") if @window < 0
            @unacked &+= bytes
            take_grant_locked
          end
          @grant.call(due) if due > 0
        end

        # Returns `false` if the limit does not permit `delta` more bytes of incomplete messages.
        def adjust_partial(delta : Int64) : Bool
          return true if delta == 0
          @mutex.synchronize do
            @partial += delta
            limit = @limit
            delta < 0 || limit.nil? || @partial <= limit
          end
        end

        # Accounts for the dictionaries that streams keep between their batches. Returns `false`
        # if the limit does not permit `delta` more bytes.
        def adjust_dictionaries(delta : Int64) : Bool
          return true if delta == 0
          @mutex.synchronize do
            @dictionaries += delta
            delta < 0 || @dictionaries <= (@limit || DEFAULT_MAX_CONNECTION_BYTES)
          end
        end

        def adjust_queued(delta : Int64) : Nil
          return if delta == 0
          due = @mutex.synchronize do
            @queued += delta
            delta < 0 ? take_grant_locked : 0_u32
          end
          @grant.call(due) if due > 0
        end

        # Bytes currently held in memory.
        def buffered_bytes : Int64
          @mutex.synchronize { @queued + @partial }
        end

        private def take_grant_locked : UInt32
          return 0_u32 if @unacked < @threshold
          if limit = @limit
            return 0_u32 if @queued > limit
          end
          due = @unacked
          @unacked = 0_u32
          @window += due
          due
        end
      end

      # :nodoc:
      #
      # End of a stream: the gRPC status on a client, the end of the request (`"0"`) on a server.
      struct StreamTrailer
        getter status : String
        getter message : String

        def initialize(@status : String, @message : String)
        end

        def ok? : Bool
          @status == "0"
        end
      end

      # :nodoc:
      alias StreamEvent = PooledMessage | StreamTrailer | Exception

      # :nodoc:
      #
      # Queue of the messages received on one HTTP/2 stream.
      #
      # The connection's reading fiber decodes DATA frames into it and never blocks; the
      # stream's WINDOW_UPDATEs are only sent as the consumer takes messages out, which limits
      # what the peer can have in flight.
      class InboundStream
        getter decoder : GrpcMessageDecoder
        property grpc_status : String? = nil
        property grpc_message : String = ""
        property on_window_update : Proc(UInt32, Nil)? = nil
        # Header fields received outside of the message stream: response headers and trailers.
        getter metadata = {} of String => String
        # Number of complete messages received so far. Only for the reading fiber.
        getter message_count = 0_u64
        # Memory accounting of the connection.
        getter budget : ReceiveBudget?
        # Bound on the size of a message, and of a decompressed Arrow IPC body.
        getter max_decompressed_bytes : Int32

        @mutex = Sync::Mutex.new
        @decoder_mutex = Sync::Mutex.new
        @queue = Deque({StreamEvent, UInt32}).new
        @notify = Channel(Nil).new(1)
        @closed = false
        @pending_partial_bytes : UInt32 = 0_u32
        @consumed_unacked_bytes : UInt32 = 0_u32
        @window_threshold : UInt32
        # What the peer may still send on this stream.
        @window : Int64
        # Bytes of an incomplete message charged to `@budget`; guarded by `@decoder_mutex`.
        @charged_partial = 0_i64

        def initialize(
          max_message_bytes : Int32,
          max_decompressed_bytes : Int32,
          initial_window : UInt32 = DEFAULT_LOCAL_WINDOW,
          encoding : String? = nil,
          @budget : ReceiveBudget? = nil,
        )
          @max_decompressed_bytes = max_decompressed_bytes
          @decoder = GrpcMessageDecoder.new(
            gzip: encoding == "gzip",
            encoding: encoding,
            max_message_bytes: max_message_bytes,
            max_decompressed_bytes: max_decompressed_bytes,
          )
          # Expanded one at a time in `#receive?`: the flow-control window limits what is queued, but
          # not what that decompresses to
          @decoder.deferred = true
          @window_threshold = Math.max(1_u32, initial_window // 2_u32)
          # Until the peer knows our SETTINGS, the default of the protocol applies
          @window = Math.max(RFC_INITIAL_WINDOW_SIZE, initial_window.to_i64)
        end

        def closed? : Bool
          @mutex.synchronize { @closed }
        end

        def merge_metadata(fields : Hash(String, String)) : Nil
          @mutex.synchronize { @metadata.merge!(fields) }
        end

        # Decodes a DATA frame payload into messages and enqueues the completed ones. Returns
        # `false` if nobody is interested in the stream any more.
        def push_data_frame(raw_frame_len : UInt32, data : Bytes, end_stream : Bool) : Bool
          first_msg : PooledMessage? = nil
          extra_msgs : Array(PooledMessage)? = nil
          exceeded = @mutex.synchronize { (@window -= raw_frame_len) < 0 }
          if exceeded
            close_decoder
            raise FlowControlError.new("The peer exceeded the flow-control window of a stream")
          end
          begin
            @decoder_mutex.synchronize do
              unless data.empty?
                @decoder.push_and_each_pooled_message(data) do |m|
                  @message_count += 1
                  if first_msg.nil?
                    first_msg = m
                  else
                    arr = extra_msgs
                    unless arr
                      arr = [first_msg.not_nil!]
                      extra_msgs = arr
                    end
                    arr << m
                  end
                end
                charge_partial_locked(@decoder.partial_bytes.to_i64)
              end
              if end_stream
                truncated = @decoder.partial_bytes > 0
                close_decoder_locked
                raise Error.new("Stream ended in the middle of a gRPC message") if truncated
              end
            end
          rescue ex
            if arr = extra_msgs
              arr.each(&.release)
            elsif fm = first_msg
              fm.release
            end
            close_decoder
            raise ex
          end

          window_inc = 0_u32
          added = 0_i64
          ok = @mutex.synchronize do
            if @closed
              false
            else
              @pending_partial_bytes &+= raw_frame_len

              if arr = extra_msgs
                total_wire = @pending_partial_bytes
                @pending_partial_bytes = 0_u32
                per_msg = total_wire // arr.size.to_u32
                rem = total_wire % arr.size.to_u32
                arr.each_with_index do |m, idx|
                  w = idx == arr.size - 1 ? (per_msg + rem) : per_msg
                  @queue << {m.as(StreamEvent), w}
                  added += m.memory_size
                end
                signal_locked
              elsif fm = first_msg
                total_wire = @pending_partial_bytes
                @pending_partial_bytes = 0_u32
                @queue << {fm.as(StreamEvent), total_wire}
                added = fm.memory_size
                signal_locked
              end

              if end_stream
                @closed = true
                @pending_partial_bytes = 0_u32
                @consumed_unacked_bytes = 0_u32
                if st = @grpc_status
                  @queue << {StreamTrailer.new(st, @grpc_message).as(StreamEvent), 0_u32}
                end
                signal_locked
              elsif @queue.empty? && (@consumed_unacked_bytes + @pending_partial_bytes) >= @window_threshold
                window_inc = @consumed_unacked_bytes + @pending_partial_bytes
                @window += window_inc
                @consumed_unacked_bytes = 0_u32
                @pending_partial_bytes = 0_u32
              end
              # Charged under the mutex: a consumer may take the message out right after it
              @budget.try(&.adjust_queued(added))

              true
            end
          end

          unless ok
            if arr = extra_msgs
              arr.each(&.release)
            elsif fm = first_msg
              fm.release
            end
            close_decoder
            return false
          end

          if window_inc > 0_u32
            @on_window_update.try(&.call(window_inc))
          end
          true
        end

        # Takes the next event, waiting up to `timeout` for it. `nil` means that the stream ended
        # without a status.
        def receive?(timeout : Time::Span? = nil) : StreamEvent?
          deadline = timeout.try { |t| Time.instant + t }
          expired = false

          loop do
            ev : StreamEvent? = nil
            found = false
            done = false
            window_inc = 0_u32

            @mutex.synchronize do
              if item = @queue.shift?
                ev, wire_bytes = item
                found = true
                if !@closed && wire_bytes > 0_u32
                  @consumed_unacked_bytes &+= wire_bytes
                  if @consumed_unacked_bytes >= @window_threshold
                    window_inc = @consumed_unacked_bytes
                    @window += window_inc
                    @consumed_unacked_bytes = 0_u32
                  end
                end
              elsif @closed
                done = true
              else
                total_pending = @consumed_unacked_bytes + @pending_partial_bytes
                if total_pending >= @window_threshold
                  window_inc = total_pending
                  @window += window_inc
                  @consumed_unacked_bytes = 0_u32
                  @pending_partial_bytes = 0_u32
                end
              end
            end

            if window_inc > 0_u32
              @on_window_update.try(&.call(window_inc))
            end

            if found
              if ev.is_a?(PooledMessage)
                @budget.try(&.adjust_queued(-ev.memory_size))
                begin
                  return @decoder.decompress(ev)
                rescue ex : Error
                  # Nothing after it can be used
                  cancel_and_drain
                  return ex
                end
              end
              return ev
            end
            return nil if done
            raise IO::TimeoutError.new("Flight stream read timed out") if expired

            if dl = deadline
              # On expiry, re-check the queue once: on a busy scheduler this fiber may only
              # resume long after the reader fiber delivered the event.
              select
              when @notify.receive
              when timeout(Math.max(dl - Time.instant, Time::Span.zero))
                expired = true
              end
            else
              @notify.receive
            end
          end
        end

        # Returns the terminal status or failure if one was already received, without taking
        # anything out of the queue.
        def terminal_event? : StreamTrailer | Exception | Nil
          @mutex.synchronize do
            return nil unless @closed
            case ev = @queue.last?.try(&.[0])
            when StreamTrailer, Exception then ev
            end
          end
        end

        def finish(status : String? = nil, message : String? = nil) : Nil
          truncated = @decoder_mutex.synchronize do
            partial = @decoder.partial_bytes > 0
            close_decoder_locked
            partial
          end
          @mutex.synchronize do
            return if @closed
            @closed = true
            @pending_partial_bytes = 0_u32
            @consumed_unacked_bytes = 0_u32
            st = status || @grpc_status
            msg = message || @grpc_message
            if truncated && (st.nil? || st == "0")
              @queue << {Error.new("Stream ended in the middle of a gRPC message").as(StreamEvent), 0_u32}
            elsif st
              @queue << {StreamTrailer.new(st, msg).as(StreamEvent), 0_u32}
            end
            signal_locked
          end
        end

        def fail(ex : Exception) : Nil
          close_decoder
          @mutex.synchronize do
            return if @closed
            @closed = true
            @pending_partial_bytes = 0_u32
            @consumed_unacked_bytes = 0_u32
            @queue << {ex.as(StreamEvent), 0_u32}
            signal_locked
          end
        end

        # Ends the stream for the consumer too: undelivered messages are released.
        def cancel_and_drain(error : Exception? = nil) : Nil
          drained : Array(PooledMessage)? = nil
          bytes = 0_i64
          @mutex.synchronize do
            @closed = true
            while item = @queue.shift?
              if (ev = item[0]).is_a?(PooledMessage)
                list = drained ||= [] of PooledMessage
                list << ev
                bytes += ev.memory_size
              end
            end
            @queue << {error.as(StreamEvent), 0_u32} if error
            @pending_partial_bytes = 0_u32
            @consumed_unacked_bytes = 0_u32
            signal_locked
          end
          drained.try(&.each(&.release))
          @budget.try(&.adjust_queued(-bytes))
          close_decoder
        end

        private def charge_partial_locked(partial : Int64) : Nil
          return unless budget = @budget
          delta = partial - @charged_partial
          @charged_partial = partial
          unless budget.adjust_partial(delta)
            raise MessageTooLargeError.new("Incomplete gRPC messages on this connection exceed max_connection_bytes")
          end
        end

        private def close_decoder : Nil
          @decoder_mutex.synchronize { close_decoder_locked }
        end

        private def close_decoder_locked : Nil
          @decoder.close
          @budget.try(&.adjust_partial(-@charged_partial)) if @charged_partial > 0
          @charged_partial = 0_i64
        end

        private def signal_locked : Nil
          select
          when @notify.send(nil)
          else
          end
        end
      end
    end
  end
end
