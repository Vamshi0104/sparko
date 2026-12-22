package local.sparko;

import com.google.gson.*;
import java.nio.file.*;
import java.io.IOException;

public final class Adapter {
    static void check(boolean ok) { if(!ok) throw new AssertionError(); }
    public static void main(String[] args) throws Exception {
        Path python=Path.of(args[0]), script=Path.of(args[1]), work=Path.of("target/vscode18").toAbsolutePath();
        JsonArray corpus=JsonParser.parseString(Files.readString(Path.of("target/pc19/corpus.json"))).getAsJsonArray();
        check(corpus.size()==8);
        Server server=new Server(python,script);
        try (server) {
            server.init();
            for(JsonElement example:corpus) {
                JsonObject entry=example.getAsJsonObject();
                String text=entry.get("text").getAsString();
                JsonObject r=server.analyze(text,null);
                check(r.equals(entry.get("result")));
                Model m=Model.render(text,r,null,false);
                for(Model.Finding f:m.findings()) {
                    String op=text.substring(f.start(),f.end());
                    check(op.matches("show|persist|cache|orderBy"));
                    if(f.code().equals("SPK001")) check(op.equals("show"));
                }
            }
            try {server.analyze("(",null); throw new AssertionError();}
            catch (Server.Invalid expected) { check(server.alive()); }
            String text=Files.readString(Path.of("editors/vscode/test/fixture.txt"));
            JsonObject r=server.analyze(text,work.resolve("hints.json"));
            JsonObject run=server.report(Path.of("tests/fixtures/run.json").toAbsolutePath());
            String rows=Model.render(text,r,run,false).rows().toString();
            for(String token:new String[]{"22580","75497328","jvm_gc_ms, value=14","81.66","91.25","→","unknown"})
                check(rows.contains(token));
            check(!Model.render(text,r,run,true).rows().toString().contains("22580"));
            JsonObject decision=server.report(work.resolve("decision.json"));
            check(Model.render(text,r,decision,false).rows().toString().contains("safety.read_only"));
            check(Model.suppression("d.show(); a=\"\"\"","SPK001")==null);
            check(Model.suppression("d.show()","SPK001").equals("d.show()  # sparko: ignore[SPK001]"));
        }
        server.close();
        for(int i=0;i<100 && server.alive();i++) Thread.sleep(10);
        check(!server.alive());
        try (Server missing=new Server(python,script.resolveSibling("missing.py"))) { throw new AssertionError(); }
        catch(IOException expected) { System.out.println("PASS 8 golden cases, all rules, UTF-16 deltas, recovery, reports, ROI, disposal, missing server"); }
    }
}
