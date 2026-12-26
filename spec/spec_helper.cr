require "compress/gzip"
require "spec"
require "../src/arrow-flight"

def with_checked_pool(limit_bytes : Int64? = nil, &block : Arrow::MemoryPool ->)
  pool = Arrow::MemoryPool.new(limit_bytes: limit_bytes)
  begin
    yield pool
    # A server that stops does not wait for its handlers, which release the batch they are sending
    deadline = Time.instant + 5.seconds
    while pool.used_bytes != 0 && Time.instant < deadline
      sleep 1.millisecond
    end
    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  ensure
    pool.trim_cache
  end
end
