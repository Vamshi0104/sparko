package sparko;

import java.util.concurrent.atomic.AtomicReferenceArray;
import org.apache.spark.Success$;
import org.apache.spark.TaskState$;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.*;

/** Test classpath only. No listener bus posts or Py4J inside the timing loop. */
public final class CallbackProbe {
    private final SparkListenerTaskEnd[] tasks = new SparkListenerTaskEnd[256];

    public CallbackProbe() {
        var metrics = TaskMetrics.empty();
        for (int i = 0; i < tasks.length; i++) {
            var info = new TaskInfo(i, i, 0, i, 1L, "1", "local",
                    TaskLocality$.MODULE$.PROCESS_LOCAL(), false);
            info.markFinished(TaskState$.MODULE$.FINISHED(), 51L);
            tasks[i] = new SparkListenerTaskEnd(0, 0, "ResultTask",
                    Success$.MODULE$, info, null, metrics);
        }
    }

    public long processCpuNs() {
        return ((com.sun.management.OperatingSystemMXBean)
            java.lang.management.ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime();
    }

    public String measure(Bridge bridge) {
        long[] samples = new long[tasks.length];
        for (int i = 0; i < tasks.length; i++) {
            long start = System.nanoTime();
            bridge.onTaskEnd(tasks[i]);
            samples[i] = System.nanoTime() - start;
        }
        return java.util.Arrays.toString(samples);
    }

    public void flood(Bridge bridge, int batches) {
        for (int i = 0; i < batches; i++)
            for (var task : tasks) bridge.onTaskEnd(task);
    }

    public long bytes(Bridge bridge) throws ReflectiveOperationException {
        var field = Bridge.class.getDeclaredField("ring");
        field.setAccessible(true);
        var rows = (AtomicReferenceArray<?>) field.get(bridge);
        if (rows.length() != 1024) throw new AssertionError();
        var pool = Bridge.class.getDeclaredField("taskSlots");
        pool.setAccessible(true);
        long[][] slots = (long[][])pool.get(bridge);
        var closed = Bridge.class.getDeclaredField("closed");
        closed.setAccessible(true);
        if (closed.getBoolean(bridge) != (slots == null)) throw new AssertionError();
        if (slots != null && slots.length != rows.length()) throw new AssertionError();
        long size = 0;
        for (int i = 0; i < rows.length(); i++) {
            Object stored = rows.get(i);
            if (stored == null) {
                if (slots != null) {
                    for (long scalar : slots[i]) if (scalar != 0) throw new AssertionError();
                }
                continue;
            }
            String row;
            if (stored instanceof long[] task) {
                if (slots == null || slots[i] != task || task.length != 19 || task[0] <= 0 || task[3] != i % 256
                    || task[5] != i % 256 || task[10] != 50) throw new AssertionError();
                StringBuilder wire = new StringBuilder("[\"task\"");
                for (long value : task) wire.append(',').append(value);
                row = wire.append(']').toString();
            } else {
                row = (String)stored;
            }
            if (row.length() > 416 || !row.chars().allMatch(c -> c < 128))
                throw new AssertionError();
            // Bound both equivalent wire bytes and retained primitive payload.
            size += stored instanceof long[] task
                ? Math.max(row.length(), task.length * Long.BYTES) : row.length();
        }
        return size;
    }
}
