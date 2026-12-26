require "sync"
require "arrow-array"

module Arrow
  module Flight
    # :nodoc:
    #
    # Finds out whether the RPCs that a fiber started during a block can be repeated.
    class RetryGuard
      @@active = Atomic(Int32).new(0)
      @@mutex = Sync::RWLock.new
      @@guards = {} of Fiber => RetryGuard

      @started = 0
      @refused = 0
      # Streams that an upload has taken data from, or closed.
      @consumed = Set(Arrow::BatchStream).new.compare_by_identity

      def self.current? : RetryGuard?
        return nil if @@active.get(:relaxed) == 0
        @@mutex.read { @@guards[Fiber.current]? }
      end

      def watch(& : -> T) : T forall T
        fiber = Fiber.current
        @@active.add(1)
        outer = @@mutex.write do
          previous = @@guards[fiber]?
          @@guards[fiber] = self
          previous
        end
        begin
          yield
        ensure
          @@mutex.write { outer ? (@@guards[fiber] = outer) : @@guards.delete(fiber) }
          @@active.sub(1)
        end
      end

      def call_started : Nil
        @started += 1
      end

      def call_refused : Nil
        @refused += 1
      end

      # Forgets the RPCs, but not what they consumed.
      def restart : Nil
        @started = @refused = 0
      end

      # Notes that an upload takes ownership of `stream`. Raises if one of an earlier attempt did, as
      # this one would find nothing left to send, and succeed.
      def self.consume(stream : Arrow::BatchStream) : Nil
        return unless guard = current?
        return if guard.@consumed.add?(stream)
        raise FlightClient::RefusedError.new("The server refused the upload, whose stream cannot be sent again")
      end

      # No server has processed any of the RPCs.
      def unprocessed? : Bool
        @started == @refused
      end
    end

    # Collects the RPCs that belong together, so that another fiber can cancel them at once.
    #
    # ```
    # scope = Arrow::Flight::CallScope.new
    # spawn { sleep 10.seconds; scope.cancel("took too long") }
    # stream = scope.run { client.do_get(ticket) }
    # stream.each_batch(&.release) # raises Arrow::CancelledError after 10 seconds
    # ```
    class CallScope
      @@active = Atomic(Int32).new(0)
      @@mutex = Sync::RWLock.new
      @@scopes = {} of Fiber => CallScope

      @mutex = Sync::Mutex.new
      @calls = Set(FlightClient::ClientCall).new.compare_by_identity
      @cancellation : CancelledError?
      # Closed by `#cancel`.
      protected getter cancelled = Channel(Nil).new

      # The scope the current fiber runs in.
      protected def self.current? : CallScope?
        return nil if @@active.get(:relaxed) == 0
        @@mutex.read { @@scopes[Fiber.current]? }
      end

      # Adds the RPCs which the current fiber starts during the block, on any client. They stay in
      # the scope until they end, which streams returned by the block may do later.
      #
      # Raises `CancelledError` if the scope was cancelled already.
      def run(& : -> T) : T forall T
        check!
        fiber = Fiber.current
        @@active.add(1)
        previous = @@mutex.write do
          outer = @@scopes[fiber]?
          @@scopes[fiber] = self
          outer
        end
        begin
          yield
        ensure
          @@mutex.write do
            if previous
              @@scopes[fiber] = previous
            else
              @@scopes.delete(fiber)
            end
          end
          @@active.sub(1)
        end
      end

      # Like `#run`, but cancels the scope with a `TimeoutError` if the block takes longer than
      # `timeout`.
      def run(timeout : Time::Span?, & : -> T) : T forall T
        finished = Channel(Nil).new
        if timeout
          spawn(name: "flight-call-timeout") do
            select
            when finished.receive?
            when timeout(timeout)
              cancel(TimeoutError.new("Flight RPC timed out after #{timeout}"))
            end
          end
        end
        begin
          run { yield }
        ensure
          finished.close
        end
      end

      # Cancels the running RPCs of this scope, and all it would run later. Whoever waits for them
      # gets a `CancelledError`.
      def cancel(reason : String? = nil) : Nil
        cancel(CancelledError.new(reason ? "Flight RPC cancelled: #{reason}" : "Flight RPC cancelled"))
      end

      private def cancel(error : CancelledError) : Nil
        calls = @mutex.synchronize do
          return if @cancellation
          @cancellation = error
          @calls.to_a.tap { @calls.clear }
        end
        @cancelled.close
        calls.each(&.cancel(error))
      end

      # Returns `true` after `#cancel`.
      def cancelled? : Bool
        !@mutex.synchronize { @cancellation }.nil?
      end

      # Raises `CancelledError` after `#cancel`.
      def check! : Nil
        @mutex.synchronize { @cancellation }.try { |error| raise error }
      end

      protected def add(call : FlightClient::ClientCall) : Nil
        error = @mutex.synchronize do
          @calls << call unless @cancellation
          @cancellation
        end
        call.cancel(error) if error
      end

      protected def delete(call : FlightClient::ClientCall) : Nil
        @mutex.synchronize { @calls.delete(call) }
      end
    end
  end
end
