package local.sparko;

import com.google.gson.JsonObject;
import com.intellij.codeInsight.daemon.DaemonCodeAnalyzer;
import com.intellij.ide.trustedProjects.TrustedProjects;
import com.intellij.openapi.Disposable;
import com.intellij.openapi.application.*;
import com.intellij.openapi.editor.*;
import com.intellij.openapi.editor.event.*;
import com.intellij.openapi.fileEditor.*;
import com.intellij.openapi.project.Project;
import com.intellij.openapi.vfs.VirtualFile;
import com.intellij.psi.*;
import com.intellij.util.concurrency.AppExecutorUtil;
import java.io.IOException;
import java.nio.file.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

public final class Session implements Disposable {
    private final Project project;
    private final ScheduledThreadPoolExecutor worker=new ScheduledThreadPoolExecutor(1,
        r -> { Thread t=new Thread(r,"Sparko local analysis"); t.setDaemon(true); return t; });
    private final AtomicLong generation=new AtomicLong();
    private ScheduledFuture<?> pending;
    private Path python, hints;
    private volatile Document active;
    private volatile Snapshot snapshot;
    private volatile Server server;
    private volatile long running;
    private volatile boolean disposed;
    private BiConsumer<String,Model> display=(status,model)->{};
    private record Snapshot(Document document,long stamp,Model model) {}

    public Session(Project project) {
        this.project=project;
        worker.setRemoveOnCancelPolicy(true);
        project.getMessageBus().connect(this).subscribe(FileEditorManagerListener.FILE_EDITOR_MANAGER,
            new FileEditorManagerListener() {
                @Override public void selectionChanged(FileEditorManagerEvent e) {
                    if (python!=null) follow();
                }
            });
        EditorFactory.getInstance().getEventMulticaster().addDocumentListener(new DocumentListener() {
            @Override public void documentChanged(DocumentEvent event) {
                if (event.getDocument()==active) {
                    if (ApplicationManager.getApplication().isDispatchThread()) refresh(null);
                    else later(()->{ if (event.getDocument()==active) refresh(null); });
                }
            }
        },this);
    }

    void bind(BiConsumer<String,Model> display) { this.display=display; }
    private boolean trusted() { return !disposed && !project.isDisposed() && TrustedProjects.isProjectTrusted(project); }
    Model current(Document doc) {
        Snapshot s=snapshot;
        return s!=null && s.document==doc && doc.getModificationStamp()==s.stamp && trusted()?s.model:null;
    }
    private void later(Runnable action) {
        ApplicationManager.getApplication().invokeLater(()->{if (!disposed && !project.isDisposed()) action.run();});
    }
    private void repaint(Document doc) {
        if (doc==null || disposed || project.isDisposed()) return;
        PsiFile file=PsiDocumentManager.getInstance(project).getCachedPsiFile(doc);
        if (file!=null && file.isValid()) DaemonCodeAnalyzer.getInstance(project).restart(file);
    }
    private void cancel(boolean disconnect) {
        generation.incrementAndGet();
        if (pending!=null) pending.cancel(false);
        Server old=server;
        if (old!=null && (disconnect || running!=0)) {
            server=null;
            old.close();
        }
        snapshot=null;
    }
    void stop() {
        cancel(true);
        python=null;
        hints=null;
        Document old=active;
        active=null;
        repaint(old);
        display.accept("Stopped. Select trusted local Python to start.",null);
    }
    void start(Path interpreter) {
        stop();
        if (!trusted()) { display.accept("Unavailable in an untrusted project.",null); return; }
        python=interpreter;
        follow();
    }
    private void follow() {
        Editor editor=FileEditorManager.getInstance(project).getSelectedTextEditor();
        Document doc=editor==null?null:editor.getDocument();
        VirtualFile file=doc==null?null:FileDocumentManager.getInstance().getFile(doc);
        cancel(true);
        Document old=active;
        active=null;
        hints=null;
        repaint(old);
        if (file==null || !file.isInLocalFileSystem() || !"py".equals(file.getExtension())) {
            display.accept("Open a local Python file.",null);
            return;
        }
        active=doc;
        refresh(null);
    }
    void select(Path path,boolean scenario) {
        if (active==null) { display.accept("Select Python and open a local Python file first.",null); return; }
        if (scenario) hints=path;
        refresh(scenario?null:path);
    }
    private void refresh(Path report) {
        if (!trusted()) { stop(); return; }
        cancel(false);
        Document doc=active;
        repaint(doc);
        if (doc.getTextLength()>Server.MAX) { display.accept("Source exceeds 256 KiB.",null); return; }
        VirtualFile file=FileDocumentManager.getInstance().getFile(doc);
        if (file==null || !file.isValid()) { stop(); return; }
        boolean dirty=FileDocumentManager.getInstance().isDocumentUnsaved(doc);
        Path source=file.toNioPath(), exe=python, scenario=hints;
        long token=generation.get(), stamp=doc.getModificationStamp();
        CharSequence chars=doc.getImmutableCharSequence();
        display.accept("Analyzing locally…",null);
        pending=worker.schedule(()->analyze(token,doc,stamp,chars,exe,scenario,report,source,dirty),
            250,TimeUnit.MILLISECONDS);
    }
    private void unavailable() {
        stop();
        display.accept("Server unavailable. Check Python 3.11+ and plugin files, then select Python again.",null);
    }
    private void analyze(long token,Document doc,long stamp,CharSequence chars,Path exe,
                         Path scenario,Path report,Path source,boolean dirty) {
        running=token;
        Server connection=server;
        try {
            if (token!=generation.get()) return;
            boolean fresh=connection==null || !connection.alive();
            if (fresh) {
                Path root=Path.of(PathManager.getJarPathForClass(Session.class)).getParent().getParent();
                connection=new Server(exe,root.resolve("server/server.py"));
                server=connection;
            }
            Server owned=connection;
            if (token!=generation.get()) { owned.close(); return; }
            if (fresh) owned.onExit(()->later(()->{
                // Cancellation detaches the old connection before terminating it.
                if (server==owned) unavailable();
            }));
            ScheduledFuture<?> timeout=AppExecutorUtil.getAppScheduledExecutorService().schedule(
                ()->{if (running==token) owned.close();},10,TimeUnit.SECONDS);
            try {
                if (fresh) owned.init();
                String text=chars.toString();
                JsonObject analysis=owned.analyze(text,scenario), run=null;
                boolean stale=false;
                if (report!=null) {
                    long before=Files.getLastModifiedTime(report).toMillis();
                    run=owned.report(report);
                    long age=System.currentTimeMillis()-before;
                    stale=dirty || age<0 || age>86400000L || before<Files.getLastModifiedTime(source).toMillis()
                        || before!=Files.getLastModifiedTime(report).toMillis();
                }
                Model result=Model.render(text,analysis,run,stale);
                later(()->{
                    if (generation.get()!=token || !trusted() || active!=doc || doc.getModificationStamp()!=stamp) return;
                    snapshot=new Snapshot(doc,stamp,result);
                    display.accept("Local analysis · select a row and Go to line",result);
                    repaint(doc);
                });
            } finally { timeout.cancel(false); }
        } catch (IOException | RuntimeException error) {
            server=null;
            if (connection!=null) connection.close();
            later(()->{
                if (generation.get()!=token) return;
                if (error instanceof Server.Invalid)
                    display.accept("Check Python syntax, 256 KiB limits or JSON. Restart to reset hints.",null);
                else unavailable();
            });
        } finally { running=0; }
    }
    @Override public void dispose() {
        disposed=true;
        cancel(true);
        worker.shutdownNow();
        active=null;
        display=(s,m)->{};
    }
}
