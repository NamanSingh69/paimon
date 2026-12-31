import org.apache.paimon.catalog.*;
import org.apache.paimon.data.*;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.predicate.*;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.*;
import org.apache.paimon.table.*;
import org.apache.paimon.table.sink.*;
import org.apache.paimon.table.source.*;
import org.apache.paimon.types.*;
import java.io.File;
import java.util.*;

/** MergeFuzz seed0 seconds dir: merge engines, changelogs, time travel, projection against a plain model. */
public class MergeFuzz extends TableFuzz {
  static Object copy(Object o) { return o instanceof BinaryString ? BinaryString.fromString(o.toString()) : o instanceof byte[] ? ((byte[]) o).clone() : o; }
  static String line(List<Col> cols, Object[] v) { StringBuilder b = new StringBuilder(); for (int i = 0; i < v.length; i++) b.append(i == 0 ? "" : ",").append(show(v[i])); return b.toString(); }
  static Object[] vals(Row w, List<Col> cols) { Object[] v = new Object[cols.size()]; for (int i = 0; i < v.length; i++) v[i] = get(w, cols.get(i)); return v; }
  static boolean eq(Object[] a, Object[] b) { if (a == null || b == null) return a == b; for (int i = 0; i < a.length; i++) if (!same(a[i], b[i])) return false; return true; }

  /** Batch read of some columns, id is always the first of them. */
  static Map<Integer, Object[]> rows(ReadBuilder rb, List<Col> cols, int[] proj, IOManager io, boolean exec) throws Exception {
    Map<Integer, Object[]> m = new TreeMap<>(); if (proj != null) rb = rb.withProjection(proj); TableRead tr = rb.newRead(); if (exec) tr = tr.executeFilter(); tr = tr.withIOManager(io);
    int n = proj == null ? cols.size() : proj.length; InternalRow.FieldGetter[] g = new InternalRow.FieldGetter[n];
    for (int i = 0; i < n; i++) g[i] = InternalRow.createFieldGetter(cols.get(proj == null ? i : proj[i]).type.nullable(), i);
    String[] bad = {null};
    try (RecordReader<InternalRow> rr = tr.createReader(rb.newScan().plan())) {
      rr.forEachRemaining(x -> { Object[] v = new Object[n]; for (int i = 0; i < n; i++) v[i] = copy(g[i].getFieldOrNull(x)); if (m.put((Integer) v[0], v) != null) bad[0] = "key twice"; if (x.getRowKind() == RowKind.DELETE || x.getRowKind() == RowKind.UPDATE_BEFORE) bad[0] = "delete row in batch read"; });
    }
    if (bad[0] != null) throw new IllegalStateException(bad[0]); return m;
  }
  static String diff(Map<Integer, Object[]> want, Map<Integer, Object[]> got, List<Col> cols) {
    for (Map.Entry<Integer, Object[]> e : want.entrySet()) { Object[] g = got.get(e.getKey()); if (g == null) return "lost: missing " + line(cols, e.getValue()); if (!eq(g, e.getValue())) return "value: is " + line(cols, g) + " not " + line(cols, e.getValue()); }
    for (Integer k : got.keySet()) if (!want.containsKey(k)) return "extra: " + line(cols, got.get(k)); return null;
  }
  static Map<Integer, Object[]> all(Map<Integer, Row> model, List<Col> cols, int[] proj) {
    Map<Integer, Object[]> m = new TreeMap<>(); for (Row w : model.values()) { Object[] v = vals(w, cols); if (proj != null) { Object[] p = new Object[proj.length]; for (int i = 0; i < p.length; i++) p[i] = v[proj[i]]; v = p; } m.put(w.id, v); } return m;
  }
  static String head(String d) { return d.substring(0, d.indexOf(':')); }

  static Object agg(String f, Object old, Object x) {
    switch (f) {
      case "last_value": return x;
      case "last_non_null_value": return x == null ? old : x;
      case "first_non_null_value": return old == null ? x : old;
      case "max": return old == null ? x : x == null ? old : cmp(x, old) > 0 ? x : old;
      case "min": return old == null ? x : x == null ? old : cmp(x, old) < 0 ? x : old;
      case "bool_and": return old == null ? x : x == null ? old : (Object) ((Boolean) old && (Boolean) x);
      case "bool_or": return old == null ? x : x == null ? old : (Object) ((Boolean) old || (Boolean) x);
      case "listagg": return old == null || (old.toString().isEmpty() && x != null) ? x : x == null || x.toString().isEmpty() ? old : BinaryString.fromString(old + "," + x);
      default: { if (old == null) return x; if (x == null) return old; if (x instanceof Integer) return (Integer) old + (Integer) x; if (x instanceof Long) return (Long) old + (Long) x; if (x instanceof Double) return (Double) old + (Double) x;
        Decimal a = (Decimal) old, b = (Decimal) x; return Decimal.fromBigDecimal(a.toBigDecimal().add(b.toBigDecimal()), a.precision(), a.scale()); }
    }
  }

  public static void main(String[] a) throws Exception {
    long seed0 = Long.parseLong(a[0]); long end = System.currentTimeMillis() + 1000L * Long.parseLong(a[1]); long tables = 0, reads = 0; Map<String, Integer> kinds = new TreeMap<>();
    for (long seed = seed0; System.currentTimeMillis() < end; seed++) {
      Random r = new Random(seed * 7919); File dir = new File(a[2], "m" + seed); String cfg = "seed " + seed; IOManager io = null; Catalog cat = null;
      try {
        cat = CatalogFactory.createCatalog(CatalogContext.create(new Path(dir.toURI().toString()))); cat.createDatabase("d", true); io = IOManager.create(new File(dir, "tmp").getPath());
        String eng = new String[] {"deduplicate", "partial-update", "aggregation", "first-row"}[r.nextInt(4)];
        String prod = eng.equals("first-row") ? (r.nextBoolean() ? "lookup" : "none") : new String[] {"none", "input", "lookup", "lookup", "full-compaction"}[r.nextInt(5)];
        boolean dv = !eng.equals("first-row") && !prod.equals("full-compaction") && !prod.equals("input") && r.nextInt(3) == 0;
        Map<String, String> o = new LinkedHashMap<>(); o.put("merge-engine", eng); o.put("changelog-producer", prod); o.put("bucket", "" + (1 + r.nextInt(2))); if (dv) o.put("deletion-vectors.enabled", "true");
        o.put("file.format", new String[] {"parquet", "orc", "avro"}[r.nextInt(3)]); if (r.nextInt(2) == 0) o.put("num-sorted-run.compaction-trigger", "" + (2 + r.nextInt(3)));
        if (prod.equals("full-compaction")) o.put("full-compaction.delta-commits", "" + (1 + r.nextInt(3))); if (r.nextInt(3) == 0) o.put("changelog-producer.row-deduplicate", "true"); if (r.nextInt(3) == 0) o.put("target-file-size", "4 kb"); if (r.nextInt(4) == 0) o.put("write-buffer-spillable", "true");
        if (r.nextInt(4) == 0) o.put("data-file.thin-mode", "true"); if (r.nextInt(4) == 0) o.put("local-merge-buffer-size", "1 mb"); if (r.nextInt(5) == 0) o.put("compaction.force-up-level-0", "true");
        ID = new Col("id", new IntType(false), 60); PART = null; List<Col> cols = new ArrayList<>(); cols.add(ID); int ncol = 1 + r.nextInt(5); Map<Col, String> fn = new HashMap<>(); Map<Col, Col> group = new HashMap<>(); Col seq = null;
        for (int i = 0; i < ncol; i++) cols.add(new Col("c" + i, randomType(r), new int[] {3, 20, 300}[r.nextInt(3)]));
        if (eng.equals("deduplicate") && r.nextInt(2) == 0) { seq = new Col("s", r.nextBoolean() ? new IntType() : new BigIntType(), 30); cols.add(1 + r.nextInt(cols.size()), seq); o.put("sequence.field", "s"); if (r.nextInt(3) == 0) o.put("sequence.field.sort-order", "descending"); }
        boolean desc = "descending".equals(o.get("sequence.field.sort-order"));
        if (eng.equals("aggregation")) for (Col c : cols) if (c != ID) {
          List<String> l = new ArrayList<>(Arrays.asList("last_value", "last_non_null_value", "first_non_null_value")); DataType t = c.type;
          if (t instanceof BooleanType) { l.add("bool_and"); l.add("bool_or"); } else if (!(t instanceof VarBinaryType)) { l.add("max"); l.add("min"); } if (t instanceof IntType || t instanceof BigIntType || t instanceof DoubleType || (t instanceof DecimalType && ((DecimalType) t).getPrecision() > 18)) { l.add("sum"); l.add("sum"); } if (t instanceof VarCharType) l.add("listagg");
          String f = l.get(r.nextInt(l.size())); fn.put(c, f); if (!f.equals("last_non_null_value") || r.nextBoolean()) o.put("fields." + c.name + ".aggregate-function", f); }
        if (eng.equals("partial-update") && ncol > 1 && r.nextInt(3) > 0) { int g = 1 + r.nextInt(2); List<Col> base = new ArrayList<>(cols.subList(1, cols.size()));
          for (int i = 0; i < g; i++) { Col gc = new Col("g" + i, r.nextBoolean() ? new IntType() : new BigIntType(), 12); StringBuilder l = new StringBuilder(); for (Col c : base) if (!group.containsKey(c) && r.nextInt(2) == 0) { group.put(c, gc); l.append(l.length() == 0 ? "" : ",").append(c.name); if (r.nextInt(3) == 0 && (c.type instanceof IntType || c.type instanceof BigIntType)) { String f = r.nextBoolean() ? "sum" : "max"; fn.put(c, f); o.put("fields." + c.name + ".aggregate-function", f); } }
            if (l.length() > 0) { cols.add(1 + r.nextInt(cols.size()), gc); group.put(gc, gc); o.put("fields." + gc.name + ".sequence-group", l.toString()); } } }
        boolean dels = eng.equals("deduplicate") && seq == null && r.nextInt(3) > 0; if (eng.equals("partial-update") && group.isEmpty() && r.nextInt(3) == 0) { o.put("partial-update.remove-record-on-delete", "true"); dels = true; }
        cfg += " " + o + " " + describe(cols); kinds.merge(eng + " " + prod + (dv ? " dv" : ""), 1, Integer::sum);
        Schema.Builder sb = Schema.newBuilder(); for (Col c : cols) sb.column(c.name, c.type); sb.primaryKey("id"); sb.options(o); Identifier id = Identifier.create("d", "t"); cat.createTable(id, sb.build(), false);
        FileStoreTable t = (FileStoreTable) cat.getTable(id); Map<Integer, Row> model = new TreeMap<>(); Map<Long, Map<Integer, Object[]>> states = new TreeMap<>(); int keys = new int[] {5, 60, 400}[r.nextInt(3)];
        StreamWriteBuilder wb = t.newStreamWriteBuilder().withCommitUser("u"); StreamTableWrite tw = null; StreamTableCommit tc = wb.newCommit(); int commits = 2 + r.nextInt(9); StringBuilder hist = new StringBuilder();
        for (int k = 0; k < commits; k++) {
          if (tw == null) { tw = wb.newWrite(); tw.withIOManager(io); } int m = new int[] {1, 5, 40, 300}[r.nextInt(4)]; hist.append(" ").append(m);
          for (int i = 0; i < m; i++) {
            Row w = new Row(); w.id = r.nextInt(keys); Row old = model.get(w.id); boolean del = dels && r.nextInt(5) == 0; if (del && eng.equals("deduplicate") && old == null && r.nextBoolean()) del = false;
            for (Col c : cols) if (c != ID) { boolean num = "sum".equals(fn.get(c)); Object x = r.nextInt(4) == 0 && c != seq ? null : num || c == seq || c.name.startsWith("g") ? small(r, c) : value(r, c.type, c.card); if (del && old != null && r.nextBoolean()) x = get(old, c); w.v.put(c, x); }
            GenericRow gr = new GenericRow(del ? RowKind.DELETE : r.nextInt(4) == 0 ? RowKind.UPDATE_AFTER : RowKind.INSERT, cols.size()); for (int j = 0; j < cols.size(); j++) gr.setField(j, get(w, cols.get(j))); tw.write(gr);
            if (del) { model.remove(w.id); continue; } if (old == null) { model.put(w.id, fresh(eng, w, cols, fn, group)); continue; }
            if (eng.equals("first-row")) continue; if (eng.equals("deduplicate")) { if (seq != null) { int cc = cmp(get(w, seq), get(old, seq)); if (desc ? cc > 0 : cc < 0) continue; } model.put(w.id, w); continue; }
            Row n = new Row(); n.id = w.id; n.v.putAll(old.v);
            if (eng.equals("aggregation")) for (Col c : cols) { if (c != ID) n.v.put(c, agg(fn.get(c), old.v.get(c), w.v.get(c))); }
            else for (Col c : cols) if (c != ID) { Col g = group.get(c); Object x = w.v.get(c), y = old.v.get(c); if (g == null) { if (x != null) n.v.put(c, x); continue; }
              Object s = w.v.get(g), so = old.v.get(g); if (s == null) continue; boolean newer = so == null || cmp(s, so) >= 0; if (fn.containsKey(c)) n.v.put(c, agg(fn.get(c), y, x)); else if (newer) n.v.put(c, x); }
            model.put(w.id, n);
          }
          boolean last = k == commits - 1; if (r.nextInt(5) == 0 || (last && prod.equals("full-compaction"))) { hist.append("F"); for (int b = 0; b < Integer.parseInt(o.get("bucket")); b++) tw.compact(BinaryRow.EMPTY_ROW, b, true); }
          tc.commit(k, tw.prepareCommit(true, k)); Long sn = t.snapshotManager().latestSnapshotId(); if (sn != null) states.put(sn, all(model, cols, null)); if (r.nextInt(4) == 0) { hist.append("|"); tw.close(); tw = null; }
        }
        if (tw != null) tw.close(); tc.close(); tables++; cfg += " commits" + hist; String key = eng + " " + prod + (dv ? " dv" : "") + (seq != null ? " seq" : "") + (group.isEmpty() ? "" : " groups"); String d;
        Map<Integer, Object[]> want = all(model, cols, null); Map<Integer, Object[]> got; long latest = t.snapshotManager().latestSnapshotId();
        try { reads++; got = rows(t.newReadBuilder(), cols, null, io, false); d = diff(want, got, cols); if (d != null) { report("FINAL " + key + " " + head(d), cfg + " | " + d); continue; } } catch (Throwable e) { report("FINAL " + key + " " + shorten(e), cfg); continue; }
        if (!dv && !eng.equals("first-row")) for (Map.Entry<Long, Map<Integer, Object[]>> e : states.entrySet()) if (r.nextInt(3) == 0) { try { reads++; got = rows(t.copy(Collections.singletonMap("scan.snapshot-id", "" + e.getKey())).newReadBuilder(), cols, null, io, false); d = diff(e.getValue(), got, cols); if (d != null) report("TRAVEL " + key + " " + head(d), cfg + " | snapshot " + e.getKey() + " " + d); } catch (Throwable x) { report("TRAVEL " + key + " " + shorten(x), cfg); } }
        for (int q = 0; q < 6; q++) { List<Integer> l = new ArrayList<>(); l.add(0); for (int i = 1; i < cols.size(); i++) if (r.nextInt(2) == 0) l.add(i); Collections.shuffle(l.subList(1, l.size()), r); int[] p = l.stream().mapToInt(x -> x).toArray(); List<Col> pc = new ArrayList<>(); for (int i : p) pc.add(cols.get(i));
          StringBuilder ds = new StringBuilder(); Predicate f = null; Ev e0 = z -> true; if (q > 0) { f = pred(r, r.nextInt(3), new PredicateBuilder(t.rowType()), cols, new ArrayList<>(model.values()), ds); e0 = ev; } final Ev ef = e0; Map<Integer, Row> sub = new TreeMap<>(); for (Row w : model.values()) if (ef.test(w)) sub.put(w.id, w); boolean x = f != null && q % 2 == 1;
          int[] pr = x ? null : p; List<Col> cc = x ? cols : pc; try { reads++; ReadBuilder rb = t.newReadBuilder(); if (f != null) rb = rb.withFilter(f); got = rows(rb, cols, pr, io, x); if (!x && f != null) { Iterator<Integer> it = got.keySet().iterator(); while (it.hasNext()) { Integer kk = it.next(); if (model.containsKey(kk) && !sub.containsKey(kk)) it.remove(); } }
            d = diff(all(sub, cols, pr), got, cc); if (d != null) report((x ? "EXEC " : f == null ? "PROJECT " : "PUSH ") + key + " " + head(d), cfg + " | " + pc.size() + " " + ds + " " + d); } catch (Throwable e) { report("QUERY " + key + " " + shorten(e), cfg + " | " + ds); } }
        if (prod.equals("lookup") || prod.equals("full-compaction") || (prod.equals("input") && eng.equals("deduplicate") && seq == null)) { boolean strict = !prod.equals("input");
          try { reads++; Map<String, String> so = new HashMap<>(); so.put("scan.mode", "from-snapshot"); so.put("scan.snapshot-id", "1"); ReadBuilder rb = t.copy(so).newReadBuilder(); StreamTableScan sc = rb.newStreamScan(); TableRead tr = rb.newRead().withIOManager(io); Map<Integer, Object[]> st = new TreeMap<>(); String[] bad = {null}; int n = cols.size(); InternalRow.FieldGetter[] g = new InternalRow.FieldGetter[n]; for (int i = 0; i < n; i++) g[i] = InternalRow.createFieldGetter(cols.get(i).type.nullable(), i);
            for (int guard = 0; guard < 200; guard++) { TableScan.Plan plan = sc.plan(); Long nx = sc.checkpoint(); if (plan.splits().isEmpty() && nx != null && nx > latest) break;
              for (Split s : plan.splits()) try (RecordReader<InternalRow> rr = tr.createReader(s)) { rr.forEachRemaining(x -> { Object[] v = new Object[n]; for (int i = 0; i < n; i++) v[i] = copy(g[i].getFieldOrNull(x)); RowKind rk = x.getRowKind(); Object[] cur = st.get(v[0]);
                if (strict && bad[0] == null) { if (rk == RowKind.INSERT && cur != null) bad[0] = "insert-over-existing: " + line(cols, v) + " over " + line(cols, cur); if ((rk == RowKind.DELETE || rk == RowKind.UPDATE_BEFORE) && !eq(cur, v)) bad[0] = "wrong-before: " + rk.shortString() + " " + line(cols, v) + " state " + (cur == null ? null : line(cols, cur)); }
                if (rk == RowKind.DELETE || rk == RowKind.UPDATE_BEFORE) st.remove(v[0]); else st.put((Integer) v[0], v); }); } }
            d = diff(want, st, cols); if (d != null) report("STREAM " + key + " " + head(d), cfg + " | " + d); else if (bad[0] != null) report("CHANGELOG " + key + " " + head(bad[0]), cfg + " | " + bad[0]);
          } catch (Throwable e) { report("STREAM " + key + " " + shorten(e), cfg); } }
      } catch (Throwable e) { report("SETUP " + shorten(e), cfg); }
      finally { try { if (io != null) io.close(); if (cat != null) cat.close(); } catch (Exception e) { } wipe(dir); }
    }
    System.out.println("tables " + tables + " reads " + reads + " " + kinds); for (Map.Entry<String, Integer> e : seen.entrySet()) System.out.println("COUNT " + e.getValue() + " " + e.getKey());
  }
  static Object small(Random r, Col c) { int x = r.nextInt(c.card); return c.type instanceof BigIntType ? (Object) (long) x : c.type instanceof IntType ? (Object) x : c.type instanceof DoubleType ? (Object) (x / 4.0) : Decimal.fromBigDecimal(new java.math.BigDecimal(java.math.BigInteger.valueOf(x), ((DecimalType) c.type).getScale()), ((DecimalType) c.type).getPrecision(), ((DecimalType) c.type).getScale()); }
  /** First row of a key: fields of a sequence group without a sequence stay empty. */
  static Row fresh(String eng, Row w, List<Col> cols, Map<Col, String> fn, Map<Col, Col> group) { if (!eng.equals("partial-update")) return w; Row n = new Row(); n.id = w.id; for (Col c : cols) if (c != ID) { Col g = group.get(c); n.v.put(c, g != null && w.v.get(g) == null ? null : w.v.get(c)); } return n; }
}
