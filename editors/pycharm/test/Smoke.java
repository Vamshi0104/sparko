package smoke;

import com.intellij.openapi.application.*;
import com.intellij.openapi.project.*;
import com.intellij.openapi.project.ex.ProjectManagerEx;
import com.intellij.openapi.fileEditor.*;
import com.intellij.openapi.command.undo.UndoManager;
import com.intellij.openapi.vfs.*;
import com.intellij.openapi.wm.*;
import com.intellij.openapi.editor.*;
import com.intellij.ide.impl.OpenProjectTask;
import com.intellij.ide.trustedProjects.TrustedProjects;
import com.intellij.codeInspection.*;
import com.intellij.psi.*;
import local.sparko.*;
import java.util.List;
import java.nio.file.*;
import java.lang.reflect.*;
import java.awt.*;
import javax.swing.*;
import java.util.concurrent.*;

public final class Smoke implements ApplicationStarter {
    static final Path root=Path.of(System.getProperty("sparko.temp"));
    static final Path python=Path.of(System.getProperty("sparko.python"));
    static void log(String s) {
        try { Files.writeString(root.resolve("steps"),s+"\n",StandardOpenOption.APPEND,StandardOpenOption.CREATE); }
        catch(Exception e) { throw new AssertionError(e); }
    }
    static void check(boolean b) { if (!b) throw new AssertionError(); }
    static <T> T edt(Callable<T> task) throws Exception {
        FutureTask<T> ft=new FutureTask<>(task);
        ApplicationManager.getApplication().invokeAndWait(ft);
        return ft.get();
    }
    static Object field(Object object,String key) throws Exception {
        Field f=object.getClass().getDeclaredField(key);
        f.setAccessible(true);
        return f.get(object);
    }
    static Object fieldUnchecked(Session session) {
        try {return field(session,"snapshot");} catch(Exception e) {throw new AssertionError(e);}
    }
    static void start(Session session, Path path) throws Exception {
        Method method=Session.class.getDeclaredMethod("start",Path.class);
        method.setAccessible(true);
        edt(()->method.invoke(session,path));
    }
    static Process process(Session session) throws Exception {
        Object server=field(session,"server");
        return server==null?null:(Process)field(server,"process");
    }
    static void await(Callable<Boolean> condition) throws Exception {
        for(int i=0;i<150;i++) {if (condition.call()) return; Thread.sleep(100);}
        throw new AssertionError("condition timeout");
    }
    static <T> T find(Component c, Class<T> type,String title) {
        if (type.isInstance(c) && (title==null || c instanceof JButton b && title.equals(b.getText())))
            return type.cast(c);
        if (c instanceof Container parent) for(Component child:parent.getComponents()) {
            T result=find(child,type,title);
            if(result!=null) return result;
        }
        return null;
    }
    static void answer(boolean ok) {
        Timer timer=new Timer(100,null);
        timer.addActionListener(event->{
            for(Window w:Window.getWindows()) if(w instanceof JDialog d && d.isShowing() &&
                d.getTitle().startsWith("Preview Sparko suppression")) {
                JOptionPane pane=(JOptionPane)d.getContentPane().getComponent(0);
                timer.stop();
                pane.setValue(ok?JOptionPane.OK_OPTION:JOptionPane.CANCEL_OPTION);
            }
        });
        timer.start();
    }
    @Override public boolean isHeadless(){return false;}
    @Override public int getRequiredModality(){return NOT_IN_EDT;}
    @Override public void main(List<String> args) {
        try {
            log("loaded "+ApplicationInfo.getInstance().getBuild());
            for (int round=0;round<2;round++) exercise(round);
            log("PASS");
            System.exit(0);
        } catch(Throwable t) {
            java.io.StringWriter sw=new java.io.StringWriter();
            t.printStackTrace(new java.io.PrintWriter(sw));log(sw.toString());System.exit(1);
        }
    }
    static void exercise(int round) throws Exception {
        // The trust dialog precedes openProject returning. Scope consent to
        // the exact generated fixture in this test profile before opening it.
        Path project=root.resolve("project");
        Path fixture=project.resolve("example.py");
        check(project.toRealPath().equals(root.toRealPath().resolve("project")));
        check(fixture.toRealPath().equals(project.toRealPath().resolve("example.py")));
        check(Path.of(System.getProperty("idea.config.path")).toRealPath()
                .equals(root.toRealPath().resolve("config")));
        byte[] digest=java.security.MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(fixture));
        check(java.util.HexFormat.of().formatHex(digest).equals(
                "8b89f2e76ad7816eac1ff744cadd0408392a39ff25080e559420931f5a88593a"));
        TrustedProjects.setProjectTrusted(project,true);
        check(TrustedProjects.isProjectTrusted(project));
        log("verified synthetic project before open");
        Project p=ProjectManagerEx.getInstanceEx().openProject(project,OpenProjectTask.build());
        check(p!=null);
        check(edt(()->{
            var sdk=com.intellij.openapi.roots.ProjectRootManager.getInstance(p).getProjectSdk();
            return sdk!=null && sdk.getHomePath()!=null && Files.isSameFile(Path.of(sdk.getHomePath()),python);
        }));
        log("verified fixture SDK");
        // Indexing and startup writes can still be in flight when openProject returns.
        // Wait off the event thread before exercising edits and server restarts.
        DumbService.getInstance(p).waitForSmartMode();
        edt(()->{check(!p.isDisposed());return null;});
        log("opened "+round);
        VirtualFile file=LocalFileSystem.getInstance().refreshAndFindFileByNioFile(root.resolve("project/example.py"));
        FileEditorManager manager=FileEditorManager.getInstance(p);
        Editor editor=edt(()->{
            check(TrustedProjects.isProjectTrusted(p));
            return manager.openTextEditor(new OpenFileDescriptor(p,file),true);
        });
        Document doc=editor.getDocument();
        String text=edt(doc::getText);
        await(()->edt(()->ToolWindowManager.getInstance(p).getToolWindow("Sparko")!=null));
        ToolWindow tool=edt(()->ToolWindowManager.getInstance(p).getToolWindow("Sparko"));
        edt(()->{tool.show();return null;});
        await(()->edt(()->tool.getContentManager().getContentCount()>0));
        Session session=p.getService(Session.class);
        check(process(session)==null && field(session,"python")==null);
        log("tool window and idle state");
        edt(()->manager.openTextEditor(new OpenFileDescriptor(p,file),true));
        await(()->edt(()->manager.getSelectedTextEditor()!=null && manager.getSelectedTextEditor().getDocument()==doc));
        start(session,root.resolve("absent"));
        await(()->field(session,"python")==null);
        start(session,python);
        await(()->field(session,"snapshot")!=null);
        Process old=process(session);
        check(old.isAlive());
        start(session,python);
        await(()->!old.isAlive() && field(session,"snapshot")!=null);
        log("missing interpreter and restart");
        Process current=process(session);
        if (round==0) {
            edt(()->{
                Component view=tool.getContentManager().getContent(0).getComponent();
                JTable table=find(view,JTable.class,null);
                check(table.getValueAt(1,0).equals("SPK001"));
                table.setRowSelectionInterval(1,1);
                find(view,JButton.class,"Go to line").doClick(0);
                check(editor.getCaretModel().getLogicalPosition().line==2);
                return null;
            });
            log("table navigation");
            ProblemDescriptor d=edt(()->{
                PsiFile psi=PsiDocumentManager.getInstance(p).getPsiFile(doc);
                ProblemDescriptor[] ds=new Inspection().checkFile(psi,InspectionManager.getInstance(p),true);
                check(ds.length==2 && ds[0].getDescriptionTemplate().startsWith("SPK001"));
                check(ds[0].getTextRangeInElement().substring(text).equals("show"));
                return ds[0];
            });
            LocalQuickFix fix=(LocalQuickFix)d.getFixes()[0];
            edt(()->{check(fix.generatePreview(p,d)!=null);answer(false);fix.applyFix(p,d);return null;});
            check(edt(doc::getText).equals(text));
            edt(()->{answer(true);fix.applyFix(p,d);check(field(session,"snapshot")==null);return null;});
            check(edt(doc::getText).contains("ignore[SPK001]"));
            edt(()->{UndoManager.getInstance(p).undo(manager.getSelectedEditor(file));return null;});
            check(edt(doc::getText).equals(text));
            await(()->field(session,"snapshot")!=null);
            log("Unicode inspection, preview, cancel, apply, invalidation and Undo");
        }
        if (round==0) {
            edt(()->{
                com.intellij.openapi.command.WriteCommandAction.runWriteCommandAction(p,()->{
                    for(int i=0;i<15;i++) {
                        doc.insertString(0,"# temporary\n");
                        check(fieldUnchecked(session)==null);
                        doc.deleteString(0,12);
                    }
                });
                return null;
            });
            await(()->field(session,"snapshot")!=null);
            check(edt(doc::getText).equals(text));
            log("rapid edits and stale result rejection");
            process(session).destroyForcibly();
            await(()->field(session,"snapshot")==null && field(session,"python")==null);
            log("idle server loss cleared diagnostics and selection");
            edt(()->{
                Editor selected=manager.openTextEditor(new OpenFileDescriptor(p,file),true);
                check(selected!=null && selected.getDocument()==doc);
                return null;
            });
            start(session,python);
            await(()->field(session,"snapshot")!=null);
        }
        Process last=process(session);
        check(edt(()->ProjectManager.getInstance().closeAndDispose(p)));
        await(()->!current.isAlive() && !last.isAlive() && p.isDisposed());
        log("closed and server terminated");
    }
}
