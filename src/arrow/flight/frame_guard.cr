require "./h2_grpc"

module Arrow
  module Flight
    module H2Grpc
      # :nodoc:
      #
      # Keeps the reading fiber of one connection from being abused by its peer.
      #
      # A fiber that always finds data to read never suspends, which would starve every other fiber
      # of a single-threaded execution context: `#pace` lets them run now and then. Frames that
      # achieve nothing are cheap to send and to process, but not free; a peer that keeps sending
      # them faster than any implementation has reason to is disconnected.
      class FrameGuard
        private PACE_FRAMES = 256
        private PACE_BYTES  = 4 * 1024 * 1024
        # Unproductive frames permitted at once, and per second in the long run. Peers that measure
        # the bandwidth-delay product send one PING per round trip while data flows, which
        # `#useful` makes up for.
        private BURST = 10_000
        private RATE  =  1_000
        # Frames of one header block. 16 of the smallest maximum size hold the largest permitted.
        private MAX_CONTINUATIONS = 256
        # WINDOW_UPDATE increments from which on the peer evidently consumes data
        private USEFUL_INCREMENT = 1024_u32

        @frames = 0
        @bytes = 0
        @tokens = BURST
        @refilled_at : Time::Instant = Time.instant
        @continuations = 0

        # To be called for every frame, before it is processed.
        def pace(frame : Frame) : Nil
          @continuations = 0 unless frame.type == FRAME_CONTINUATION
          @frames += 1
          @bytes += frame.payload.size
          return if @frames < PACE_FRAMES && @bytes < PACE_BYTES
          @frames = 0
          @bytes = 0
          # Unlike `Fiber.yield`, this also runs the event loop, which wakes fibers waiting for IO
          sleep Time::Span.zero
        end

        # Accounts for a frame without effect on any RPC.
        def useless : Nil
          return if (@tokens -= 1) >= 0
          now = Time.instant
          earned = ((now - @refilled_at).total_seconds * RATE).clamp(0, BURST).to_i
          raise ResourceLimitError.new("Too many HTTP/2 frames without effect") if earned == 0
          @tokens = earned - 1
          @refilled_at = now
        end

        def useful : Nil
          @tokens += 1 if @tokens < BURST
        end

        def data(frame : Frame) : Nil
          frame.payload.empty? && !frame.end_stream? ? useless : useful
        end

        def window_update(increment : UInt32) : Nil
          useful if increment >= USEFUL_INCREMENT
        end

        def continuation : Nil
          return if (@continuations += 1) <= MAX_CONTINUATIONS
          raise ResourceLimitError.new("More than #{MAX_CONTINUATIONS} CONTINUATION frames in a header block")
        end
      end
    end
  end
end
