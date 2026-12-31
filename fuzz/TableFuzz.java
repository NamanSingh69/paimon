import org.apache.paimon.catalog.*;
import org.apache.paimon.data.*;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.*;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.*;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.*;
import org.apache.paimon.table.source.*;
import org.apache.paimon.types.*;
import java.io.File;
import java.math.BigDecimal;
import java.util.*;

/** TableFuzz seed0 seconds dir. */
public class TableFuzz {
  static final Map<String, Integer> seen = new TreeMap<>();
  static boolean trace = false;
  static class Col { String name; DataType type; int card; int added; Col(String n, DataType t, int c) { name = n; type = t; card = c; } }
  static class Row { int id; Object part; Map<Col, Object> v = new HashMap<>(); }

  static void report(String sig, String detail) {
    int n = seen.merge(sig, 1, Integer::sum);
    if (n <= 2) { System.out.println("DIFF " + sig); System.out.println("     " + detail); }
  }

  static String shorten(Throwable e) {
    Throwable c = e; while (c.getCause() != null) c = c.getCause();
    StringBuilder b = new StringBuilder(c.getClass().getSimpleName() + ": " + String.valueOf(c.getMessage()).replaceAll("[0-9a-f-]{8,}|[0-9]+", "#").replaceAll("\\s+", " "));
    if (b.length() > 160) b.setLength(160);
    int k = 0; for (StackTraceElement s : c.getStackTrace()) if (s.getClassName().contains("paimon") && k++ < 3) b.append(" @").append(s.getClassName().replaceAll(".*\\.", "")).append(".").append(s.getMethodName());
    return b.toString();
  }

  static DataType randomType(Random r) {
    switch (r.nextInt(15)) {
      case 0: return new BooleanType();
      case 1: return new TinyIntType();
      case 2: return new SmallIntType();
      case 3: return new IntType();
      case 4: return new BigIntType();
      case 5: return new DecimalType(9, 2);
      case 6: return new DecimalType(24, 3);
      case 7: return new DateType();
      case 8: return new TimeType(3);
      case 9: return new TimestampType(new int[] {0, 3, 6, 9}[r.nextInt(4)]);
      case 10: return new LocalZonedTimestampType(new int[] {3, 6, 9}[r.nextInt(3)]);
      case 11: return new DoubleType();
      case 12: return new FloatType();
      case 13: return new VarBinaryType(20);
      default: return new VarCharType(VarCharType.MAX_LENGTH);
    }
  }

  static Object value(Random r, DataType t, int card) {
    int x = r.nextInt(card) - card / 3; if (t instanceof TimestampType || t instanceof LocalZonedTimestampType) { if (x < 0) return Timestamp.fromEpochMillis(x * 1000L); } boolean ext = r.nextInt(12) == 0;
    switch (t.getTypeRoot()) {
      case BOOLEAN: return r.nextInt(3) == 0;
      case TINYINT: return ext ? (r.nextBoolean() ? Byte.MIN_VALUE : Byte.MAX_VALUE) : (byte) (x % 100);
      case SMALLINT: return ext ? (r.nextBoolean() ? Short.MIN_VALUE : Short.MAX_VALUE) : (short) x;
      case INTEGER: return ext ? (r.nextBoolean() ? Integer.MIN_VALUE : Integer.MAX_VALUE) : x;
      case DATE: return x * 37;
      case TIME_WITHOUT_TIME_ZONE: return (x + card) * 1000 % 86400000;
      case BIGINT: return ext ? (r.nextBoolean() ? Long.MIN_VALUE : Long.MAX_VALUE) : (long) x;
      case DECIMAL: { DecimalType d = (DecimalType) t; return Decimal.fromBigDecimal(new BigDecimal(java.math.BigInteger.valueOf(x), d.getScale()), d.getPrecision(), d.getScale()); }
      case TIMESTAMP_WITHOUT_TIME_ZONE: case TIMESTAMP_WITH_LOCAL_TIME_ZONE: {
        int p = t instanceof TimestampType ? ((TimestampType) t).getPrecision() : ((LocalZonedTimestampType) t).getPrecision();
        if (p == 0) return Timestamp.fromEpochMillis(x * 1000L);
        if (p == 3) return Timestamp.fromEpochMillis(x);
        long ns = p == 6 ? x * 1000L : x * 250L; long ms = Math.floorDiv(ns, 1000000L);
        return Timestamp.fromEpochMillis(ms, (int) (ns - ms * 1000000L)); }
      case DOUBLE: return x / 4.0;
      case FLOAT: return x / 4.0f;
      case VARBINARY: { byte[] b = new byte[Math.abs(x) % 5]; for (int i = 0; i < b.length; i++) b[i] = (byte) (x * 31 + i * 7); return b; }
      default: { String[] a = {"", "a", "ab", "\uffff", "\ud83d\ude00", "b_%", "zz"}; String s = a[Math.floorMod(x, a.length)] + (x / a.length); if (ext) s = s + "longer than sixteen characters " + x; return BinaryString.fromString(s); }
    }
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static int cmp(Object a, Object b) {
    if (a instanceof byte[]) { byte[] x = (byte[]) a, y = (byte[]) b; for (int i = 0; i < Math.min(x.length, y.length); i++) if (x[i] != y[i]) return (x[i] & 255) - (y[i] & 255); return x.length - y.length; }
    return ((Comparable) a).compareTo(b);
  }
  static boolean same(Object a, Object b) { return a == null || b == null ? a == b : cmp(a, b) == 0; }
  static String show(Object o) { return o instanceof byte[] ? Arrays.toString((byte[]) o) : String.valueOf(o); }

  static Object cast(Object v, DataType from, DataType to) {
    if (v == null) return null;
    if (v instanceof Number && to instanceof SmallIntType) return ((Number) v).shortValue();
    if (v instanceof Number && to instanceof IntType) return ((Number) v).intValue();
    if (v instanceof Number && to instanceof BigIntType) return ((Number) v).longValue();
    if (v instanceof Float && to instanceof DoubleType) return ((Float) v).doubleValue();
    if (to instanceof DecimalType) { DecimalType d = (DecimalType) to; BigDecimal b = v instanceof Decimal ? ((Decimal) v).toBigDecimal() : BigDecimal.valueOf(((Number) v).longValue()); return Decimal.fromBigDecimal(b, d.getPrecision(), d.getScale()); }
    if (to instanceof VarCharType) return BinaryString.fromString(v instanceof Decimal ? ((Decimal) v).toBigDecimal().toPlainString() : v.toString());
    throw new IllegalStateException();
  }
  static DataType widen(Random r, DataType t) {
    switch (t.getTypeRoot()) {
      case TINYINT: return r.nextBoolean() ? new SmallIntType() : new BigIntType();
      case SMALLINT: return r.nextBoolean() ? new IntType() : new BigIntType();
      case INTEGER: return r.nextInt(3) == 0 ? new VarCharType(VarCharType.MAX_LENGTH) : r.nextBoolean() ? new BigIntType() : new DecimalType(16, 2);
      case BIGINT: return r.nextBoolean() ? new VarCharType(VarCharType.MAX_LENGTH) : new DecimalType(24, 3);
      case FLOAT: return new DoubleType();
      case DECIMAL: return ((DecimalType) t).getPrecision() == 9 ? (r.nextBoolean() ? new DecimalType(24, 5) : new VarCharType(VarCharType.MAX_LENGTH)) : null;
      default: return null;
    }
  }

  interface Ev { boolean test(Row w); }
  static Ev ev;

  static Object get(Row w, Col c) { return c == ID ? w.id : c == PART ? w.part : w.v.get(c); }
  static Col ID, PART;

  static Predicate leaf(Random r, PredicateBuilder pb, List<Col> cols, List<Row> rows, StringBuilder d) {
    int i = r.nextInt(cols.size()); Col c = cols.get(i);
    Object w0 = rows.isEmpty() || r.nextInt(3) == 0 ? value(r, c.type, c.card) : get(rows.get(r.nextInt(rows.size())), c);
    Object v = w0 == null ? value(r, c.type, c.card) : w0; Object w = value(r, c.type, c.card);
    int op = r.nextInt(c.type instanceof VarCharType ? 14 : 11); d.append(c.name).append(" op").append(op).append(" ").append(show(v));
    if (op >= 11 && r.nextBoolean()) { String s = v.toString(); v = BinaryString.fromString(s.substring(0, s.isEmpty() ? 0 : s.offsetByCodePoints(0, 1))); d.append("~").append(v); }
    final Object lit = v;
    switch (op) {
      case 0: ev = z -> get(z, c) != null && cmp(get(z, c), lit) == 0; return pb.equal(i, v);
      case 1: ev = z -> get(z, c) != null && cmp(get(z, c), lit) != 0; return pb.notEqual(i, v);
      case 2: ev = z -> get(z, c) != null && cmp(get(z, c), lit) < 0; return pb.lessThan(i, v);
      case 3: ev = z -> get(z, c) != null && cmp(get(z, c), lit) <= 0; return pb.lessOrEqual(i, v);
      case 4: ev = z -> get(z, c) != null && cmp(get(z, c), lit) > 0; return pb.greaterThan(i, v);
      case 5: ev = z -> get(z, c) != null && cmp(get(z, c), lit) >= 0; return pb.greaterOrEqual(i, v);
      case 6: ev = z -> get(z, c) == null; return pb.isNull(i);
      case 7: ev = z -> get(z, c) != null; return pb.isNotNull(i);
      case 8: { d.append("..").append(show(w)); ev = z -> get(z, c) != null && cmp(get(z, c), lit) >= 0 && cmp(get(z, c), w) <= 0; return pb.between(i, v, w); }
      case 9: case 10: {
        List<Object> l = new ArrayList<>(); l.add(v); int n = r.nextInt(5) == 0 ? 25 : r.nextInt(4); for (int k = 0; k < n; k++) l.add(value(r, c.type, c.card));
        boolean nul = r.nextInt(6) == 0; if (nul) l.add(null); for (Object o : l) d.append(",").append(show(o));
        if (op == 9) { ev = z -> { Object x = get(z, c); if (x == null) return false; for (Object o : l) if (o != null && cmp(x, o) == 0) return true; return false; }; return pb.in(i, l); }
        ev = z -> { Object x = get(z, c); if (x == null || nul) return false; for (Object o : l) if (cmp(x, o) == 0) return false; return true; }; return pb.notIn(i, l); }
      case 11: ev = z -> get(z, c) != null && get(z, c).toString().startsWith(lit.toString()); return pb.startsWith(i, v);
      case 12: ev = z -> get(z, c) != null && get(z, c).toString().endsWith(lit.toString()); return pb.endsWith(i, v);
      default: ev = z -> get(z, c) != null && get(z, c).toString().contains(lit.toString()); return pb.contains(i, v);
    }
  }

  static Predicate pred(Random r, int depth, PredicateBuilder pb, List<Col> cols, List<Row> rows, StringBuilder d) {
    if (depth == 0 || r.nextInt(3) == 0) return leaf(r, pb, cols, rows, d);
    boolean and = r.nextBoolean(); d.append(and ? "and(" : "or(");
    Predicate a = pred(r, depth - 1, pb, cols, rows, d); Ev ea = ev; d.append(" ; ");
    Predicate b = pred(r, depth - 1, pb, cols, rows, d); Ev eb = ev; d.append(")");
    ev = and ? z -> ea.test(z) && eb.test(z) : z -> ea.test(z) || eb.test(z);
    return and ? PredicateBuilder.and(a, b) : PredicateBuilder.or(a, b);
  }

  /** Reads rows and checks each value against the model; returns ids. */
  static List<Integer> read(ReadBuilder rb, boolean exec, List<Col> cols, Map<Integer, Row> model, IOManager io, Ev only) throws Exception {
    List<Integer> ids = new ArrayList<>(); TableRead tr = rb.newRead(); if (exec) tr = tr.executeFilter(); tr = tr.withIOManager(io);
    InternalRow.FieldGetter[] g = new InternalRow.FieldGetter[cols.size()];
    for (int i = 0; i < g.length; i++) g[i] = InternalRow.createFieldGetter(cols.get(i).type.nullable(), i);
    String[] bad = {null};
    try (RecordReader<InternalRow> rr = tr.createReader(rb.newScan().plan())) {
      rr.forEachRemaining(x -> {
        int id = x.getInt(0);
        if (only != null) { Row z = new Row(); z.id = id; for (int i = 1; i < g.length; i++) { Object o = g[i].getFieldOrNull(x); if (cols.get(i) == PART) z.part = o; else z.v.put(cols.get(i), o); } if (!only.test(z)) return; }
        ids.add(id); Row m = model.get(id);
        if (m == null) { bad[0] = "row " + id + " does not exist"; return; }
        for (int i = 0; i < g.length; i++) { Object o = g[i].getFieldOrNull(x); if (!same(o, get(m, cols.get(i)))) bad[0] = "row " + id + " column " + cols.get(i).name + " " + cols.get(i).type + " is " + show(o) + " not " + show(get(m, cols.get(i))); }
      });
    }
    if (bad[0] != null) throw new IllegalStateException("VALUE " + bad[0]);
    Collections.sort(ids); return ids;
  }

  public static void main(String[] a) throws Exception {
    long seed0 = Long.parseLong(a[0]); long end = System.currentTimeMillis() + 1000L * Long.parseLong(a[1]);
    long tables = 0, reads = 0, skipped = 0;
    for (long seed = seed0; System.currentTimeMillis() < end; seed++) {
      Random r = new Random(seed * 7919); File dir = new File(a[2], "w" + seed); String cfg = "seed " + seed; IOManager io = null; Catalog cat = null;
      try {
        cat = CatalogFactory.createCatalog(CatalogContext.create(new Path(dir.toURI().toString()))); cat.createDatabase("d", true);
        io = IOManager.create(new File(dir, "tmp").getPath());
        boolean pk = r.nextInt(2) == 0; boolean parted = r.nextInt(3) == 0; boolean dv = pk && r.nextInt(2) == 0; boolean partial = pk && !dv && r.nextInt(3) == 0;
        List<Col> cols = new ArrayList<>(); ID = new Col("id", new IntType(false), 60); PART = null; cols.add(ID);
        Map<String, String> o = new LinkedHashMap<>();
        int ncol = 1 + r.nextInt(4); for (int i = 0; i < ncol; i++) cols.add(new Col("c" + i, randomType(r), new int[] {3, 20, 300}[r.nextInt(3)]));
        if (parted) { DataType[] pt = {new IntType(), new DateType(), new BooleanType(), new VarCharType(VarCharType.MAX_LENGTH), new BigIntType()}; PART = new Col("p", pt[r.nextInt(pt.length)], 3); cols.add(PART); }
        String fmt = new String[] {"parquet", "orc", "avro", "parquet"}[r.nextInt(4)]; o.put("file.format", fmt);
        if (pk) { o.put("bucket", "" + (1 + r.nextInt(2))); if (dv) o.put("deletion-vectors.enabled", "true"); if (partial) { o.put("merge-engine", "partial-update"); o.put("ignore-delete", "true"); } if (r.nextInt(3) == 0) o.put("num-sorted-run.compaction-trigger", "2"); }
        else if (r.nextInt(3) == 0) { o.put("bucket", "3"); o.put("bucket-key", r.nextBoolean() ? "id" : "c0"); } else o.put("bucket", "-1");
        for (String ix : new String[] {"bloom-filter", "bitmap", "bsi", "range-bitmap"}) if (r.nextInt(3) == 0) {
          StringBuilder l = new StringBuilder();
          for (Col c : cols) { if (c == PART) continue; boolean num = c.type instanceof DecimalType ? ((DecimalType) c.type).getPrecision() < 18 : !(c.type instanceof BooleanType || c.type instanceof DoubleType || c.type instanceof FloatType || c.type instanceof VarBinaryType || c.type instanceof VarCharType);
            if (ix.equals("bsi") && (!num || c.type instanceof BigIntType)) continue; if (ix.equals("bitmap") && c.type instanceof VarBinaryType) continue;
            if (!ix.equals("bsi") && (c.type instanceof DecimalType || c.type instanceof VarBinaryType || (ix.equals("bloom-filter") && c.type instanceof BooleanType))) continue;
            if (r.nextInt(3) > 0) l.append(l.length() == 0 ? "" : ",").append(c.name); }
          if (l.length() > 0) o.put("file-index." + ix + ".columns", l.toString()); }
        if (r.nextInt(2) == 0) o.put("file-index.in-manifest-threshold", "1 b");
        if (r.nextInt(3) == 0) o.put("metadata.stats-mode", new String[] {"none", "counts", "full", "truncate(2)"}[r.nextInt(4)]);
        if (r.nextInt(3) == 0) o.put("file.block-size", "4 kb"); if (r.nextInt(3) == 0) { o.put("parquet.page.size", "256"); o.put("parquet.page.row.count.limit", "20"); }
        if (r.nextInt(3) == 0) o.put("target-file-size", "8 kb");
        cfg += " " + (pk ? "pk " : "append ") + o + " " + describe(cols);
        Schema.Builder sb = Schema.newBuilder(); for (Col c : cols) sb.column(c.name, c.type);
        if (parted) sb.partitionKeys("p"); if (pk) { if (parted) sb.primaryKey("id", "p"); else sb.primaryKey("id"); }
        sb.options(o); Identifier id = Identifier.create("d", "t"); cat.createTable(id, sb.build(), false);
        Map<Integer, Row> model = new TreeMap<>(); int next = 0, colNo = 100; int rounds = 1 + r.nextInt(5); StringBuilder hist = new StringBuilder();
        for (int round = 0; round < rounds; round++) {
          if (round > 0 && r.nextInt(3) == 0) {
            int k = 1 + r.nextInt(ncol); Col c = cols.get(k); int what = r.nextInt(4);
            boolean bk = c.name.equals(o.get("bucket-key")); boolean idx = false; for (Map.Entry<String, String> e : o.entrySet()) if (e.getKey().startsWith("file-index.") && Arrays.asList(e.getValue().split(",")).contains(c.name)) idx = true;
            if (what == 0) { Col n = new Col("n" + colNo++, randomType(r), 20); cat.alterTable(id, SchemaChange.addColumn(n.name, n.type), false); cols.add(n); hist.append(" add ").append(n.name).append(" ").append(n.type); }
            else if (what == 1 && !bk && !idx) { String n = "r" + colNo++; cat.alterTable(id, SchemaChange.renameColumn(c.name, n), false); hist.append(" rename ").append(c.name).append(" ").append(n); c.name = n; }
            else if (what >= 2 && !bk) { DataType n = widen(r, c.type); if (n != null) { try { cat.alterTable(id, SchemaChange.updateColumnType(c.name, n), false); } catch (Exception e) { n = null; } if (n != null) { hist.append(" type ").append(c.name).append(" ").append(n); for (Row w : model.values()) w.v.put(c, cast(w.v.get(c), c.type, n)); c.type = n; } } }
          }
          Table t = cat.getTable(id); hist.append(" write"); BatchWriteBuilder wb = t.newBatchWriteBuilder(); int m = new int[] {1, 10, 60, 800}[r.nextInt(4)];
          Map<Integer, Row> upd = new HashMap<>();
          try (BatchTableWrite tw = wb.newWrite(); BatchTableCommit tc = wb.newCommit()) {
            tw.withIOManager(io); boolean sorted = r.nextInt(3) == 0; int base = r.nextInt(5);
            for (int i = 0; i < m; i++) {
              Row w = new Row(); w.id = pk ? r.nextInt(400) : next++; Row old = pk ? model.get(w.id) : null;
              if (PART != null) w.part = old != null ? old.part : (!pk && r.nextInt(6) == 0) ? null : value(r, PART.type, 3);
              boolean del = pk && !partial && old != null && r.nextInt(4) == 0;
              for (Col c : cols) if (c != ID && c != PART) { Object x = r.nextInt(6) == 0 ? null : value(r, c.type, sorted ? 2 : c.card); if (sorted && x instanceof Integer && c.type instanceof IntType) x = base * 10 + i / 20; w.v.put(c, x); }
              GenericRow gr = new GenericRow(del ? RowKind.DELETE : RowKind.INSERT, cols.size()); for (int k = 0; k < cols.size(); k++) gr.setField(k, get(w, cols.get(k)));
              tw.write(gr);
              if (del) model.remove(w.id); else { if (partial && old != null) for (Col c : cols) if (c != ID && c != PART && w.v.get(c) == null) w.v.put(c, old.v.get(c)); model.put(w.id, w); }
            }
            tc.commit(tw.prepareCommit());
          }
        }
        tables++; cfg += " history" + hist; Table t = cat.getTable(id); List<Row> rows = new ArrayList<>(model.values());
        List<Integer> all = new ArrayList<>(model.keySet());
        List<Integer> got = null; try { reads++; got = read(t.newReadBuilder(), false, cols, model, io, null); } catch (Throwable e) { report("BASE " + shorten(e), cfg); continue; }
        if (!got.equals(all)) { report("BASE rows", cfg + " expected " + all.size() + " got " + got.size()); continue; }
        PredicateBuilder pb = new PredicateBuilder(t.rowType());
        for (int q = 0; q < 25; q++) {
          StringBuilder d = new StringBuilder(); Predicate p; try { p = pred(r, r.nextInt(3), pb, cols, rows, d); } catch (Throwable e) { report("BUILD " + shorten(e), cfg + " " + d); continue; }
          Ev e0 = ev; List<Integer> want = new ArrayList<>(); for (Row w : rows) if (e0.test(w)) want.add(w.id);
          String key = (pk ? dv ? "pk-dv " : partial ? "pk-partial " : "pk " : "append ") + fmt + " " + (d.indexOf("(") == 0 || d.indexOf("and(") >= 0 || d.indexOf("or(") >= 0 ? "compound" : d.toString().split(" ")[1] + " " + typeOf(cols, d.toString().split(" ")[0]));
          try { reads++; got = read(t.newReadBuilder().withFilter(p), true, cols, model, io, null); if (!got.equals(want)) report("EXEC " + key, cfg + " | " + d + " expected " + want.size() + " got " + got.size()); } catch (Throwable e) { report("EXEC " + key + " " + shorten(e), cfg + " | " + d); }
          try { reads++; got = read(t.newReadBuilder().withFilter(p), false, cols, model, io, e0); List<Integer> f = new ArrayList<>(); for (int x : got) if (e0.test(model.get(x))) f.add(x); if (!f.equals(want)) report("PUSH " + key, cfg + " | " + d + " expected " + want.size() + " got " + f.size() + " after filtering"); } catch (Throwable e) { report("PUSH " + key + " " + shorten(e), cfg + " | " + d); }
          if (q % 5 == 0) { int lim = 1 + r.nextInt(30);
            try { reads++; got = read(t.newReadBuilder().withFilter(p).withLimit(lim), false, cols, model, io, e0); int f = 0; for (int x : got) if (e0.test(model.get(x))) f++; if (f < Math.min(lim, want.size())) report("LIMIT " + key.split(" ")[0], cfg + " | " + d + " limit " + lim + " matching " + want.size() + " got " + f); } catch (Throwable e) { report("LIMIT " + shorten(e), cfg + " | " + d); }
            int i = r.nextInt(cols.size()); Col c = cols.get(i); boolean asc = r.nextBoolean(), nf = r.nextBoolean();
            try { reads++; got = read(t.newReadBuilder().withFilter(p).withLimit(lim), true, cols, model, io, null); int f = 0; for (int x : got) if (e0.test(model.get(x))) f++; if (f < Math.min(lim, want.size()) || f < got.size()) report("LIMITEXEC " + key.split(" ")[0], cfg + " | " + d + " limit " + lim + " matching " + want.size() + " got " + f + " of " + got.size()); } catch (Throwable e) { report("LIMITEXEC " + shorten(e), cfg + " | " + d); }
            TopN tn = new TopN(new FieldRef(i, c.name, t.rowType().getTypeAt(i)), asc ? SortValue.SortDirection.ASCENDING : SortValue.SortDirection.DESCENDING, nf ? SortValue.NullOrdering.NULLS_FIRST : SortValue.NullOrdering.NULLS_LAST, lim);
            try { reads++; got = read(t.newReadBuilder().withTopN(tn), false, cols, model, io, null); List<Row> gr = new ArrayList<>(); for (int x : got) gr.add(model.get(x));
              Comparator<Row> co = (x, y) -> { Object u = get(x, c), v = get(y, c); if (u == null || v == null) return u == v ? 0 : (u == null) == nf ? -1 : 1; return asc ? cmp(u, v) : cmp(v, u); };
              List<Row> s1 = new ArrayList<>(rows); s1.sort(co); gr.sort(co); int n = Math.min(lim, s1.size()); boolean ok = gr.size() >= n; for (int k = 0; ok && k < n; k++) ok = co.compare(s1.get(k), gr.get(k)) == 0;
              if (!ok) report("TOPN " + key.split(" ")[0] + " " + c.type.getTypeRoot(), cfg + " | " + c.name + " " + asc + " nullsFirst " + nf + " " + lim + " rows " + rows.size() + " got " + gr.size()); } catch (Throwable e) { report("TOPN " + shorten(e), cfg + " | " + c.name + " " + lim); }
            try { reads++; got = read(t.newReadBuilder().withFilter(p).withTopN(tn), false, cols, model, io, e0); List<Row> gr = new ArrayList<>(); for (int x : got) gr.add(model.get(x));
              Comparator<Row> co = (x, y) -> { Object u = get(x, c), v = get(y, c); if (u == null || v == null) return u == v ? 0 : (u == null) == nf ? -1 : 1; return asc ? cmp(u, v) : cmp(v, u); };
              List<Row> s1 = new ArrayList<>(); for (Row w : rows) if (e0.test(w)) s1.add(w); s1.sort(co); gr.sort(co); int n = Math.min(lim, s1.size()); boolean ok = gr.size() >= n; for (int k = 0; ok && k < n; k++) ok = co.compare(s1.get(k), gr.get(k)) == 0;
              if (!ok) report("TOPNFILTER " + key.split(" ")[0] + " " + c.type.getTypeRoot(), cfg + " | " + c.name + " " + asc + " nullsFirst " + nf + " " + lim + " filter " + d + " matching " + want.size() + " got " + gr.size()); } catch (Throwable e) { report("TOPNFILTER " + shorten(e), cfg + " | " + c.name + " " + lim); } }
        }
      } catch (Throwable e) { skipped++; report("SETUP " + shorten(e), cfg); }
      finally { try { if (io != null) io.close(); if (cat != null) cat.close(); } catch (Exception e) { } wipe(dir); }
    }
    System.out.println("tables " + tables + " reads " + reads + " skipped " + skipped);
    for (Map.Entry<String, Integer> e : seen.entrySet()) System.out.println("COUNT " + e.getValue() + " " + e.getKey());
  }
  static void wipe(File f) { File[] l = f.listFiles(); if (l != null) for (File x : l) wipe(x); f.delete(); }
  static String describe(List<Col> l) { StringBuilder b = new StringBuilder(); for (Col c : l) b.append(c.name).append(" ").append(c.type).append(", "); return b.toString(); }
  static String typeOf(List<Col> l, String n) { for (Col c : l) if (c.name.equals(n)) return c.type.getTypeRoot().toString(); return "?"; }
}
