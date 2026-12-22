package local.sparko;

import com.google.gson.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import static java.nio.charset.StandardCharsets.UTF_8;

/** One sequential connection, exclusively owned by one analysis worker. */
final class Server implements AutoCloseable {
    static final int MAX = 262144;
    private final Process process;
    private final InputStream in;
    private final OutputStream out;
    private int id;
    private String previous;
    private long revision;

    Server(Path python, Path script) throws IOException {
        if (!python.isAbsolute() || !Files.isExecutable(python) || !Files.isRegularFile(script))
            throw new IOException();
        ProcessBuilder builder = new ProcessBuilder(python.toString(), "-I", "-S", "-B", script.toString());
        builder.directory(script.getParent().toFile());
        builder.environment().clear();
        process = builder.redirectError(ProcessBuilder.Redirect.DISCARD).start();
        in = process.getInputStream();
        out = process.getOutputStream();
    }

    void init() throws IOException {
        JsonObject params = new JsonObject();
        params.addProperty("protocol", 1);
        JsonObject r = call("initialize", params);
        if (r.get("protocol").getAsInt()!=1 || r.get("schema").getAsInt()!=1 ||
                !"utf-16".equals(r.get("encoding").getAsString())) throw new IOException();
    }

    static final class Invalid extends IOException {
        private static final long serialVersionUID = 1L;
    }

    private JsonObject call(String method, JsonObject params) throws IOException {
        JsonObject msg = new JsonObject();
        msg.addProperty("jsonrpc","2.0");
        msg.addProperty("id", ++id);
        msg.addProperty("method",method);
        msg.add("params",params);
        byte[] body = msg.toString().getBytes(UTF_8);
        if (body.length > MAX*8) throw new Invalid();
        out.write(("Content-Length: "+body.length+"\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        out.write(body);
        out.flush();
        StringBuilder header = new StringBuilder();
        while (!header.toString().endsWith("\r\n\r\n")) {
            int b = in.read();
            if (b < 0 || header.length()>=80) throw new IOException();
            header.append((char)b);
        }
        if (!header.toString().matches("Content-Length: [0-9]{1,7}\\r\\n\\r\\n")) throw new IOException();
        int count = Integer.parseInt(header.substring(16).trim());
        if (count<1 || count>MAX*8) throw new IOException();
        byte[] response=in.readNBytes(count);
        if (response.length!=count) throw new EOFException();
        JsonObject m=JsonParser.parseString(new String(response,UTF_8)).getAsJsonObject();
        if (!"2.0".equals(m.get("jsonrpc").getAsString()) || m.get("id").getAsInt()!=id)
            throw new IOException();
        if (m.has("error")) throw new Invalid();
        return m.getAsJsonObject("result");
    }

    JsonObject analyze(String text, Path hints) throws IOException {
        if (text.getBytes(UTF_8).length>MAX) throw new Invalid();
        JsonObject p=new JsonObject();
        if (previous==null) p.addProperty("text",text);
        else {
            int start=0, oldEnd=previous.length(), end=text.length();
            while (start<Math.min(oldEnd,end) && previous.charAt(start)==text.charAt(start)) start++;
            if (start>0 && Character.isHighSurrogate(text.charAt(start-1))) start--;
            while (oldEnd>start && end>start && previous.charAt(oldEnd-1)==text.charAt(end-1)) {
                oldEnd--; end--;
            }
            if (end<text.length() && Character.isLowSurrogate(text.charAt(end))) { oldEnd++; end++; }
            p.addProperty("base",revision);
            p.addProperty("start",start);
            p.addProperty("end",oldEnd);
            p.addProperty("insert",text.substring(start,end));
        }
        p.addProperty("version",++revision);
        if (hints!=null) p.addProperty("hints",hints.toString());
        previous=null;
        JsonObject result=call("sparko/analyze",p);
        if (!"sparko.analysis".equals(result.get("kind").getAsString()) ||
                result.get("schema_version").getAsInt()!=1 || result.get("version").getAsLong()!=revision)
            throw new IOException();
        previous=text;
        return result;
    }

    JsonObject report(Path path) throws IOException {
        JsonObject p=new JsonObject();
        p.addProperty("path",path.toString());
        return call("sparko/report",p);
    }

    void onExit(Runnable action) { process.onExit().thenRun(action); }
    boolean alive() { return process.isAlive(); }
    @Override public void close() { process.toHandle().destroyForcibly(); }
}
