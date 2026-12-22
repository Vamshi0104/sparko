package local.sparko;

import com.google.gson.*;
import java.util.*;

record Model(List<Finding> findings, List<Row> rows) {
    record Finding(int start, int end, String code, String message) {}
    record Row(String item, String value, int line) {}

    static String value(JsonObject o,String key) {
        JsonElement e=o.get(key);
        return e==null || e.isJsonNull() ? "unknown" : e.isJsonArray() ? e.toString() : e.getAsString();
    }

    static int offset(int[] lines, JsonObject point) {
        int line=point.get("line").getAsInt(), column=point.get("character").getAsInt();
        if (line<0 || line>=lines.length-1 || column<0 || column>=lines[line+1]-lines[line])
            throw new IllegalArgumentException();
        return lines[line]+column;
    }

    static Model render(String text, JsonObject result, JsonObject report, boolean stale) {
        int[] lines=new int[(int)text.chars().filter(c->c=='\n').count()+2];
        for (int i=0,j=1;i<text.length();i++) if (text.charAt(i)=='\n') lines[j++]=i+1;
        lines[lines.length-1]=text.length()+1;
        List<Finding> findings=new ArrayList<>();
        List<Row> rows=new ArrayList<>();
        JsonObject sim=result.getAsJsonObject("simulation");
        String roi=value(sim,"roi_percent");
        if (!roi.equals("unknown")) roi+="%";
        rows.add(new Row("Modeled ROI",roi+" · actual savings unknown",0));
        for (String key:List.of("diagnostics","costs")) for (JsonElement e:result.getAsJsonArray(key)) {
            JsonObject d=e.getAsJsonObject();
            boolean cost=key.equals("costs");
            JsonObject r=cost ? d : d.getAsJsonObject("range");
            int start=offset(lines,r.getAsJsonObject("start")),end=offset(lines,r.getAsJsonObject("end"));
            if (start>=end) throw new IllegalArgumentException();
            String code=cost ? "Cost" : value(d,"rule_id");
            String message=cost ? "Potentially costly Spark operation. Check execution metrics." :
                value(d,"reason")+". "+value(d,"remedy")+" Confidence "+value(d,"confidence")+". Modeled ROI "+roi;
            findings.add(new Finding(start,end,code,message));
            rows.add(new Row(code,message,r.getAsJsonObject("start").get("line").getAsInt()+1));
        }
        rows.add(new Row("Static DAG","Top-level paths only"+(result.get("truncated").getAsBoolean()?" · first 128 nodes":""),0));
        for (JsonElement e:result.getAsJsonArray("graph")) {
            JsonObject n=e.getAsJsonObject();
            rows.add(new Row("Node "+value(n,"id"),value(n,"parents")+" → "+value(n,"id")+" · "+value(n,"op"),
                n.get("line").isJsonNull()?0:n.get("line").getAsInt()));
        }
        if (stale) rows.add(new Row("Stale report","Save source and select a matching recent report",0));
        else if (report!=null) {
            rows.add(new Row("Local snapshot","No verified link to file. Task GC times can overlap.",0));
            for (String key:List.of("source","partial","window","action","reason","confidence","effect","outcome_reason"))
                rows.add(new Row(key.equals("window")?"window (ms)":key,value(report,key),0));
            for (String key:List.of("jvm_gc_ms","memory_spill_bytes","disk_spill_bytes"))
                rows.add(new Row(key,value(report.getAsJsonObject("metrics"),key),0));
        }
        return new Model(List.copyOf(findings), List.copyOf(rows));
    }

    static String suppression(String line, String code) {
        if (!code.matches("SPK00[1-5]") || line.contains("#") || line.contains("\"\"\"") ||
                line.contains("'''") || line.stripTrailing().endsWith("\\")) return null;
        return line+"  # sparko: ignore["+code+"]";
    }
}
