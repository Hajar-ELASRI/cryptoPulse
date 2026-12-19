# The 8 HBase tables of docs/hbase-only.md section 3, run by hadoop-init with `hbase shell -n`.
# Creates what is missing and adds a missing column family; never drops or rewrites data.

# One region per symbol from the start: rows before BTCUSDT, BTCUSDT..., ETHUSDT...
# Only for the two tables that hold months of history; the others start with one region.
SYMBOL_SPLITS = %w[BTCUSDT ETHUSDT].freeze
THIRTY_DAYS = 30 * 24 * 60 * 60 # TTL is in seconds

TABLES = {
  'trades' => { families: %w[t], splits: SYMBOL_SPLITS },
  'indicators' => { families: %w[i] },
  'candles' => { families: %w[p v a], splits: SYMBOL_SPLITS },
  'alerts' => { families: %w[a] },
  'articles' => { families: %w[c s] },
  'news_by_symbol' => { families: %w[n] },
  'runs' => { families: %w[r] },
  'rejected' => { families: %w[e], ttl: THIRTY_DAYS }
}.freeze

def family_options(family, table)
  options = { NAME => family, VERSIONS => 1 }
  options[TTL] = table[:ttl] if table[:ttl]
  options
end

begin
  status 'simple'
  existing = list
  TABLES.each do |name, table|
    families = table[:families]
    if existing.include?(name)
      present = get_table(name).table.getDescriptor.getColumnFamilyNames.map { |family| String.from_java_bytes(family) }
      (families - present).each do |family|
        puts "#{name}: adding family #{family}"
        alter name, family_options(family, table)
      end
      puts "#{name}: present (families #{(present | families).sort.join(', ')})"
    else
      arguments = families.map { |family| family_options(family, table) }
      arguments << { SPLITS => table[:splits] } if table[:splits]
      create name, *arguments
      details = ["families #{families.join(', ')}"]
      details << "split at #{table[:splits].join(', ')}" if table[:splits]
      details << "TTL #{table[:ttl]} s" if table[:ttl]
      puts "#{name}: created with #{details.join(', ')}"
    end
  end
rescue StandardError, Java::JavaLang::Exception => e
  puts "ERROR: #{e}"
  exit 1
end
exit 0
