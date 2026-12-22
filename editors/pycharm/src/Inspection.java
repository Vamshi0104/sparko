package local.sparko;

import com.intellij.codeInsight.intention.preview.IntentionPreviewInfo;
import com.intellij.codeInspection.*;
import com.intellij.openapi.command.WriteCommandAction;
import com.intellij.openapi.editor.Document;
import com.intellij.openapi.project.Project;
import com.intellij.openapi.util.TextRange;
import com.intellij.openapi.util.text.HtmlChunk;
import com.intellij.psi.*;
import java.util.ArrayList;
import javax.swing.*;

public final class Inspection extends LocalInspectionTool {
    @Override public ProblemDescriptor[] checkFile(PsiFile file, InspectionManager manager, boolean onTheFly) {
        Session session=file.getProject().getServiceIfCreated(Session.class);
        if (session==null || file.getVirtualFile()==null) return null;
        Document doc=PsiDocumentManager.getInstance(file.getProject()).getCachedDocument(file);
        Model model=doc==null?null:session.current(doc);
        if (model==null || file.getTextLength()!=doc.getTextLength()) return null;
        var problems=new ArrayList<ProblemDescriptor>();
        for (Model.Finding f:model.findings()) {
            int line=doc.getLineNumber(f.start());
            boolean safe=Model.suppression(row(doc,line),f.code())!=null;
            problems.add(manager.createProblemDescriptor(file,new TextRange(f.start(),f.end()),
                f.code()+" · "+f.message(),ProblemHighlightType.WEAK_WARNING,onTheFly,
                safe ? new LocalQuickFix[]{new Suppress(doc.getModificationStamp(),line,f.code())} : LocalQuickFix.EMPTY_ARRAY));
        }
        return problems.toArray(ProblemDescriptor[]::new);
    }
    static String row(Document doc,int line) {
        return doc.getText(new TextRange(doc.getLineStartOffset(line),doc.getLineEndOffset(line)));
    }
    record Suppress(long stamp,int line,String code) implements LocalQuickFix {
        @Override public String getFamilyName() { return "Preview Sparko suppression "+code; }
        @Override public boolean startInWriteAction() { return false; }
        @Override public IntentionPreviewInfo generatePreview(Project p,ProblemDescriptor d) {
            return new IntentionPreviewInfo.Html(HtmlChunk.text("Append  # sparko: ignore["+code+"] on line "+(line+1)+". Undo restores the line."));
        }
        private boolean valid(Project project,Document doc) {
            if (project.isDisposed() || doc==null || !doc.isWritable() || doc.getModificationStamp()!=stamp) return false;
            Model model=project.getService(Session.class).current(doc);
            return model!=null && model.findings().stream().anyMatch(f->code.equals(f.code()) && doc.getLineNumber(f.start())==line);
        }
        @Override public void applyFix(Project project,ProblemDescriptor descriptor) {
            PsiFile file=descriptor.getPsiElement().getContainingFile();
            Document doc=PsiDocumentManager.getInstance(project).getDocument(file);
            if (!valid(project,doc)) return;
            String before=row(doc,line), after=Model.suppression(before,code);
            if (after==null) return;
            JTextArea diff=new JTextArea("− "+before+"\n+ "+after+"\nUndo restores this line.",4,70);
            diff.setEditable(false);
            if (JOptionPane.showConfirmDialog(null,new JScrollPane(diff),getFamilyName(),
                    JOptionPane.OK_CANCEL_OPTION)==JOptionPane.OK_OPTION) {
                WriteCommandAction.runWriteCommandAction(project,getFamilyName(),null,()->{
                    if (valid(project,doc) && before.equals(row(doc,line)))
                        doc.replaceString(doc.getLineStartOffset(line),doc.getLineEndOffset(line),after);
                },file);
            }
        }
    }
}
