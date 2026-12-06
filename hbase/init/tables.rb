# HBase tables of docs/hadoop-hbase.md section 5, run by hadoop-init with `hbase shell -n`.
# Creates what is missing and adds a missing column family; never drops or rewrites data.

TABLES = {
  'trades_history' => %w[t],
  'candles' => %w[p v a]
}.freeze
# One region per symbol from the start: rows before BTCUSDT, BTCUSDT..., ETHUSDT...
SPLIT_POINTS = %w[BTCUSDT ETHUSDT].freeze

begin
  status 'simple'
  existing = list
  TABLES.each do |table, families|
    if existing.include?(table)
      present = get_table(table).table.getDescriptor.getColumnFamilyNames.map { |name| String.from_java_bytes(name) }
      (families - present).each do |family|
        puts "#{table}: adding family #{family}"
        alter table, NAME => family, VERSIONS => 1
      end
      puts "#{table}: present (families #{present.sort.join(', ')})"
    else
      create table, *families.map { |family| { NAME => family, VERSIONS => 1 } }, SPLITS => SPLIT_POINTS
      puts "#{table}: created with families #{families.join(', ')}, split at #{SPLIT_POINTS.join(', ')}"
    end
  end
rescue StandardError, Java::JavaLang::Exception => e
  puts "ERROR: #{e}"
  exit 1
end
exit 0
