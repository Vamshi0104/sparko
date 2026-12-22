package sparko;

import java.lang.management.ManagementFactory;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;
import org.apache.spark.SparkContext;
import org.apache.spark.Success$;
import org.apache.spark.scheduler.*;
import org.apache.spark.storage.RDDBlockId;

/** One shared-queue listener, one leased consumer. No Python callbacks or worker threads. */
public final class Bridge extends SparkListener {
    private static final int SIZE = 1024;
    private static final String VERSION = "1/3.5.10/2.12.18";
    private final AtomicReferenceArray<Object> ring = new AtomicReferenceArray<>(SIZE);
    // Single producer, synchronized consumer. A slot belongs to the producer
    // only after read advances past its prior row. Do not expose it to Py4J.
    private volatile long[][] taskSlots = new long[SIZE][19];
    private final AtomicLong dropped = new AtomicLong(), invalid = new AtomicLong();
    private final AtomicLong nanos = new AtomicLong();
    // Spark serializes delivery on the shared listener queue.
    private volatile long written, read;
    private volatile boolean closed;
    private String owner;

    public static String protocol() { return VERSION; }

    public static synchronized Bridge attach(SparkContext sc, String token, String version) {
        if (!VERSION.equals(version) || !sc.version().equals("3.5.10") || sc.isStopped()
                || !scala.util.Properties.versionNumberString().equals("2.12.18")) return null;
        Bridge found = null;
        for (var listener : sc.listenerBus().listeners()) {
            if (listener instanceof Bridge b) {
                if (found != null || b.owner != null || b.closed) return null;
                found = b;
            }
        }
        if (found == null) {
            found = new Bridge();
            sc.addSparkListener(found);
        }
        found.owner = token;
        return found;
    }

    public static synchronized void detach(SparkContext sc, String token) {
        for (var listener : sc.listenerBus().listeners()) {
            if (listener instanceof Bridge b && token.equals(b.owner)) {
                b.closed = true;
                b.taskSlots = null;
                sc.removeSparkListener(b);
                for (int i = 0; i < SIZE; i++) b.ring.set(i, null);
            }
        }
    }

    private static long id(String value) {
        if (value == null || value.isEmpty() || value.length() > 18) return -1;
        for (int i = 0; i < value.length(); i++)
            if (value.charAt(i) < '0' || value.charAt(i) > '9') return -1;
        return Long.parseLong(value);
    }

    private static long executor(String name) {
        return "driver".equals(name) ? -2 : id(name);
    }

    private static long property(java.util.Properties p, String key) {
        return p == null ? -1 : id(p.getProperty(key));
    }

    private void emit(String kind, long... fields) {
        long w = written;
        if (closed) return;
        if (w - read >= SIZE) { dropped.incrementAndGet(); return; }
        StringBuilder out = new StringBuilder("[\"").append(kind).append("\",")
                .append(System.currentTimeMillis());
        for (long field : fields) out.append(',').append(field);
        publish(w, out.append(']').toString());
    }

    private void publish(long w, Object row) {
        int slot = (int)(w % SIZE);
        ring.set(slot, row);
        written = w + 1;
        if (closed) ring.set(slot, null);
    }

    private void capture(Runnable fn) {
        long start = System.nanoTime();
        try { if (!closed) fn.run(); }
        catch (RuntimeException | LinkageError error) { invalid.incrementAndGet(); }
        finally { nanos.addAndGet(System.nanoTime() - start); }
    }

    @Override public void onJobStart(SparkListenerJobStart e) {
        capture(() -> {
            emit("job", e.jobId(), property(e.properties(), "spark.sql.execution.id"),
                    property(e.properties(), "sparko.action.v1"));
            var stages = e.stageInfos().iterator();
            for (int i = 0; stages.hasNext(); i++) {
                if (i == 128) { dropped.incrementAndGet(); break; }
                var stage = stages.next();
                var shuffle = stage.shuffleDepId();
                emit("link", e.jobId(), stage.stageId(),
                    shuffle.isDefined() ? ((Number)shuffle.get()).longValue() : -1);
            }
        });
    }

    @Override public void onJobEnd(SparkListenerJobEnd e) {
        capture(() -> emit("end", e.jobId(), e.jobResult() == JobSucceeded$.MODULE$ ? 1 : 0));
    }

    @Override public void onStageCompleted(SparkListenerStageCompleted e) {
        capture(() -> {
            var s = e.stageInfo();
            emit("stage", s.stageId(), s.attemptNumber(), s.numTasks(), s.failureReason().isEmpty() ? 1 : 0);
            var rdds = s.rddInfos().iterator();
            for (int i = 0; rdds.hasNext(); i++) {
                if (i == 128) { dropped.incrementAndGet(); break; }
                emit("rdd", s.stageId(), s.attemptNumber(), rdds.next().id());
            }
        });
    }

    @Override public void onTaskEnd(SparkListenerTaskEnd e) {
        // Snapshot scalars only. Never keep TaskInfo, TaskMetrics or the event.
        long start = System.nanoTime();
        try {
            if (closed) return;
            long w = written;
            if (w - read >= SIZE) { dropped.incrementAndGet(); return; }
            long[][] slots = taskSlots;
            if (slots == null) return;
            long[] row = slots[(int)(w % SIZE)];
            var t = e.taskInfo();
            var m = e.taskMetrics();
            row[0] = System.currentTimeMillis();
            row[1] = e.stageId();
            row[2] = e.stageAttemptId();
            row[3] = t.index();
            row[4] = t.attemptNumber();
            row[5] = t.taskId();
            row[6] = executor(t.executorId());
            row[7] = t.partitionId();
            row[8] = t.speculative() ? 1 : 0;
            row[9] = e.reason() == Success$.MODULE$ ? 1 : 0;
            row[10] = t.duration();
            row[11] = m == null ? -1 : m.shuffleReadMetrics().localBytesRead();
            row[12] = m == null ? -1 : m.shuffleReadMetrics().remoteBytesRead();
            row[13] = m == null ? -1 : m.shuffleWriteMetrics().bytesWritten();
            row[14] = m == null ? -1 : m.diskBytesSpilled();
            row[15] = m == null ? -1 : m.memoryBytesSpilled();
            row[16] = m == null ? -1 : m.jvmGCTime();
            row[17] = m == null ? -1 : m.peakExecutionMemory();
            row[18] = m == null ? -1 : m.inputMetrics().bytesRead();
            publish(w, row);
        } catch (RuntimeException | LinkageError error) {
            invalid.incrementAndGet();
        } finally {
            nanos.addAndGet(System.nanoTime() - start);
        }
    }

    @Override public void onExecutorAdded(SparkListenerExecutorAdded e) {
        capture(() -> emit("add", executor(e.executorId())));
    }
    @Override public void onExecutorRemoved(SparkListenerExecutorRemoved e) {
        capture(() -> emit("lost", executor(e.executorId())));
    }
    @Override public void onBlockManagerAdded(SparkListenerBlockManagerAdded e) {
        capture(() -> emit("capacity", executor(e.blockManagerId().executorId()), e.maxMem()));
    }
    @Override public void onBlockManagerRemoved(SparkListenerBlockManagerRemoved e) {
        capture(() -> emit("removed", executor(e.blockManagerId().executorId())));
    }
    @Override public void onUnpersistRDD(SparkListenerUnpersistRDD e) {
        capture(() -> emit("unpersist", e.rddId()));
    }
    @Override public void onBlockUpdated(SparkListenerBlockUpdated e) {
        capture(() -> {
            var b = e.blockUpdatedInfo();
            if (b.blockId() instanceof RDDBlockId r)
                emit("block", executor(b.blockManagerId().executorId()), r.rddId(), r.splitIndex(),
                     b.memSize(), b.diskSize());
        });
    }

    // Only local mode shares the executor JVM. Never use a remote driver's GC as executor GC.
    private static String sample(SparkContext sc) {
        if (!sc.isLocal()) return "null";
        long gc = 0;
        var beans = ManagementFactory.getGarbageCollectorMXBeans();
        for (var bean : beans) {
            long ms = bean.getCollectionTime();
            if (ms < 0) { gc = -1; break; }
            gc += ms;
        }
        var mm = sc.env().memoryManager();
        return "[" + ManagementFactory.getRuntimeMXBean().getUptime() + "," +
            (beans.isEmpty() ? -1 : gc) + "," + (mm.maxOnHeapStorageMemory() + mm.maxOffHeapStorageMemory())
            + "," + mm.storageMemoryUsed() + "," + mm.executionMemoryUsed() + "]";
    }

    public synchronized String pull(SparkContext sc, String token, int limit) {
        if (!token.equals(owner) || closed || sc.isStopped() || limit < 1 || limit > 256
                || !sc.listenerBus().listeners().contains(this)) return null;
        var counter = sc.listenerBus().metrics().metricRegistry().getCounters()
            .get("queue.shared.numDroppedEvents");
        long until = Math.min(written, read + limit);
        StringBuilder rows = new StringBuilder((int)(until - read) * 80);
        while (read < until) {
            if (rows.length() > 0) rows.append(',');
            Object row = ring.getAndSet((int)(read % SIZE), null);
            if (row instanceof long[] task) {
                rows.append("[\"task\"");
                for (long value : task) rows.append(',').append(value);
                java.util.Arrays.fill(task, 0L);
                rows.append(']');
            } else {
                rows.append((String)row);
            }
            read++;
        }
        return "[" + System.currentTimeMillis() + "," + (written - read) + "," + dropped.get()
            + "," + invalid.get() + "," + nanos.get() + "," + (counter == null ? -1 : counter.getCount())
            + "," + sample(sc) + ",[" + rows + "]]";
    }
}
