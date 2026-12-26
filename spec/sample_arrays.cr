# Arrays of the types added in Arrow format order, with nulls, child names other than the
# defaults, non-nullable children, and child metadata.
module SampleArrays
  extend self

  ROWS = 6

  private alias DT = Arrow::DataType
  private alias F = Arrow::Field

  def all(pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
    fixed_width(pool) + nested(pool)
  end

  def fixed_width(pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
    i32 = [1, nil, 3, 0, 86_399, 7] of Int32?
    i64 = [86_400_000_i64, nil, -86_400_000_i64, 0_i64, 5_i64 * 86_400_000, 0_i64] of Int64?
    times = [86_400_000_i64, nil, 1_i64, 0_i64, 5_i64 * 86_400_000, 0_i64] of Int64?
    wide = [Arrow::Int256.new(1), nil, Arrow::Int256.pow10(60), -Arrow::Int256.pow10(70), Arrow::Int256.zero, Arrow::Int256.new(-1)] of Arrow::Int256?
    half = [1.5, nil, -0.25, 0.0, 65504, 2].map { |v| v.try { |x| Arrow::Float16.new(x) }.as(Arrow::Float16?) }
    [
      Arrow::Float16Array.from_nullable(half, pool: pool),
      Arrow::Int32Array.from_nullable(i32, pool: pool, data_type: DT.time32(Arrow::TimeUnit::Second)),
      Arrow::Int32Array.from_nullable(i32, pool: pool, data_type: DT.time32(Arrow::TimeUnit::Millisecond)),
      Arrow::Int64Array.from_nullable(times, pool: pool, data_type: DT.time64(Arrow::TimeUnit::Microsecond)),
      Arrow::Int64Array.from_nullable(times, pool: pool, data_type: DT.time64(Arrow::TimeUnit::Nanosecond)),
      Arrow::Int64Array.from_nullable(i64, pool: pool, data_type: DT.date64),
      Arrow::Int32Array.from_nullable(i32, pool: pool, data_type: DT.decimal32(7, 2)),
      Arrow::Int64Array.from_nullable(i64, pool: pool, data_type: DT.decimal64(18, -3)),
      Arrow::Int256Array.from_nullable(wide, pool: pool, data_type: DT.decimal256(76, 10)),
      Arrow::FixedSizeBinaryArray.from_nullable(["abc".to_slice, nil, "\0\0\0".to_slice, "xyz".to_slice, "123".to_slice, "éa".to_slice] of Bytes?, 3, pool: pool),
      Arrow::FixedSizeBinaryArray.from_nullable([Bytes.empty, nil, Bytes.empty, Bytes.empty, Bytes.empty, Bytes.empty] of Bytes?, 0, pool: pool),
    ] of Arrow::ColumnArray
  end

  def nested(pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
    [
      list_view(pool), fixed_size_list(pool), union(pool, Arrow::UnionMode::Sparse), union(pool, Arrow::UnionMode::Dense),
      run_end_encoded(pool), nesting(pool), dictionary(pool),
    ] of Arrow::ColumnArray
  end

  # An element field that differs from the default in every way.
  def element(type : DT, nullable : Bool = false) : F
    F.new("élément", type, nullable: nullable, metadata: {"ARROW:extension:name" => "my.custom", "k" => ""})
  end

  def strings(pool : Arrow::MemoryPool, count : Int32) : Arrow::ColumnArray
    Arrow::Utf8ViewArray.from_values(Array.new(count) { |i| i.odd? ? "a string longer than twelve bytes #{i}" : "s#{i}" }, pool: pool)
  end

  # Overlapping, out of order, null, and empty rows.
  def list_view(pool : Arrow::MemoryPool) : Arrow::ListViewArray
    builder = Arrow::ListViewArrayBuilder.new(pool: pool)
    builder.append_view(3, 2)
    builder.append_view(0, 4)
    builder.append_null
    builder.append_view(5, 0)
    builder.append_view(4, 1)
    builder.append_view(0, 1)
    values = strings(pool, 5)
    builder.finish(values, DT.list_view(element(values.data_type)))
  end

  def fixed_size_list(pool : Arrow::MemoryPool) : Arrow::FixedSizeListArray
    builder = Arrow::FixedSizeListArrayBuilder.new(2, pool: pool)
    ROWS.times { |i| i == 1 ? builder.append_null : builder.append_list }
    values = Arrow::Int64Array.from_values(Array.new(ROWS * 2, &.to_i64), pool: pool)
    builder.finish(values, DT.fixed_size_list(element(DT.int64), 2))
  end

  def union(pool : Arrow::MemoryPool, mode : Arrow::UnionMode) : Arrow::UnionArray
    fields = [element(DT.int64), F.new("s", DT.utf8_view)]
    builder = Arrow::UnionArrayBuilder.new(DT.union(fields, mode, [7_i8, 3_i8]), pool: pool)
    [7, 3, 3, 7, 7, 3].each { |id| builder.append(id) }
    count = mode.sparse? ? ROWS : 3
    texts = Array(String?).new(count) { |i| i == 1 ? nil : "union member number #{i}" }
    builder.finish([
      Arrow::Int64Array.from_values(Array.new(count, &.to_i64), pool: pool),
      Arrow::Utf8ViewArray.from_nullable(texts, pool: pool),
    ] of Arrow::ColumnArray)
  end

  def run_end_encoded(pool : Arrow::MemoryPool, ends : DT = DT.int16) : Arrow::RunEndEncodedArray
    builder = Arrow::RunEndEncodedArrayBuilder.new(ends, pool: pool)
    {2, 1, 3}.each { |count| builder.append_run(count) }
    values = Arrow::Int32Array.from_nullable([5, nil, -5] of Int32?, pool: pool, data_type: DT.decimal32(5, 1))
    builder.finish(values)
  end

  # FixedSizeList<ListView<...>> next to unions inside a struct.
  def nesting(pool : Arrow::MemoryPool) : Arrow::StructArray
    views = list_view(pool)
    lists = Arrow::FixedSizeListArray.new(views, 1, ROWS, nil, DT.fixed_size_list(element(views.data_type, nullable: true), 1))
    children = [lists, union(pool, Arrow::UnionMode::Dense), run_end_encoded(pool, DT.int64)] of Arrow::ColumnArray
    fields = children.map_with_index { |child, i| F.new("f#{i}", child.data_type, metadata: {"i" => i.to_s}) }
    validity = Arrow::ValidityBitmapBuilder.new(ROWS, pool: pool)
    ROWS.times { |i| validity.append(i != 2) }
    Arrow::StructArray.new(fields.map(&.name), children, ROWS, validity.finish, DT.struct_type(fields))
  end

  def dictionary(pool : Arrow::MemoryPool) : Arrow::DictionaryArray
    keys = Arrow::Int32Array.from_nullable([5, nil, 1, 1, 0, 2] of Int32?, pool: pool)
    values = Arrow::FixedSizeBinaryArray.from_values(%w(aa bb cc dd ee ff).map(&.to_slice), 2, pool: pool)
    type = DT.new(Arrow::TypeKind::Dictionary, child_types: [DT.int32, values.data_type], keys_sorted: true)
    Arrow::DictionaryArray.new(keys, values, keys.validity.try(&.retain), type)
  end
end
