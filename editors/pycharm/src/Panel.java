package local.sparko;

import com.intellij.ide.trustedProjects.TrustedProjects;
import com.intellij.openapi.editor.*;
import com.intellij.openapi.fileEditor.FileEditorManager;
import com.intellij.openapi.project.Project;
import com.intellij.openapi.wm.*;
import java.awt.*;
import java.io.File;
import javax.swing.*;
import javax.swing.table.DefaultTableModel;

public final class Panel implements ToolWindowFactory {
    @Override public void createToolWindowContent(Project project,ToolWindow window) {
        Session session=project.getService(Session.class);
        JPanel view=new JPanel(new BorderLayout());
        JPanel toolbar=new JPanel(new FlowLayout(FlowLayout.LEADING));
        JLabel status=new JLabel("Select a trusted local interpreter. No Python runs on project open.");
        DefaultTableModel rows=new DefaultTableModel(new String[]{"Item","Evidence or static relationship","Line"},0) {
            @Override public boolean isCellEditable(int r,int c) { return false; }
        };
        JTable table=new JTable(rows);
        table.getAccessibleContext().setAccessibleName("Sparko suggestions, static DAG and local run evidence");
        table.getColumnModel().getColumn(1).setPreferredWidth(700);
        table.setAutoResizeMode(JTable.AUTO_RESIZE_OFF);
        session.bind((message,model)->{
            status.setText(message);
            rows.setRowCount(0);
            if (model!=null) for (Model.Row r:model.rows())
                rows.addRow(new Object[]{r.item(),r.value(),r.line()>0?r.line():null});
        });
        for (String name:new String[]{"Select / restart Python","ROI hints","Run report","Go to line","Stop"}) {
            JButton button=new JButton(name);
            toolbar.add(button);
            button.addActionListener(event->{
                if (name.equals("Stop")) { session.stop(); return; }
                if (!TrustedProjects.isProjectTrusted(project)) {session.stop();status.setText("Unavailable in an untrusted project.");return;}
                if (name.equals("Go to line")) {
                    int row=table.getSelectedRow();
                    Editor editor=FileEditorManager.getInstance(project).getSelectedTextEditor();
                    if (row>=0 && editor!=null && session.current(editor.getDocument())!=null &&
                            rows.getValueAt(row,2) instanceof Integer line) {
                        editor.getCaretModel().moveToOffset(editor.getDocument().getLineStartOffset(line-1));
                        editor.getScrollingModel().scrollToCaret(ScrollType.CENTER);
                        editor.getContentComponent().requestFocusInWindow();
                    }
                    return;
                }
                JFileChooser picker=new JFileChooser();
                picker.setDialogTitle(name);
                if (picker.showOpenDialog(view)!=JFileChooser.APPROVE_OPTION) return;
                File file=picker.getSelectedFile();
                if (name.startsWith("Select")) {
                    JTextArea detail=new JTextArea("Run this Python 3.11+ executable for local Python files in this project?\n"+
                        file.getAbsolutePath()+"\nOnly choose an executable you trust. It can run arbitrary code.");
                    detail.setEditable(false);
                    if (JOptionPane.showConfirmDialog(view,detail,"Trust interpreter until Stop or project close?",
                            JOptionPane.OK_CANCEL_OPTION)==JOptionPane.OK_OPTION) session.start(file.toPath());
                } else session.select(file.toPath(),name.equals("ROI hints"));
            });
        }
        view.add(toolbar,BorderLayout.NORTH);
        view.add(new JScrollPane(table),BorderLayout.CENTER);
        view.add(status,BorderLayout.SOUTH);
        var manager=window.getContentManager();
        manager.addContent(manager.getFactory().createContent(view,"",false));
    }
}
