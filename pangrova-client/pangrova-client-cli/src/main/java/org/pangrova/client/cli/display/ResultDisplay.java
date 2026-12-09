package org.pangrova.client.cli.display;

import org.pangrova.transport.client.ResultCursor;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;

/** Bounded query row presentation; owns neither the cursor nor the query lifecycle. */
public final class ResultDisplay {
    public static final int PAGE_ROWS = 128;

    private final List<String> headers;
    private final PrintStream output;
    private final TerminalStyle style;
    private final List<List<String>> page = new ArrayList<>(PAGE_ROWS);
    private long rowCount;

    ResultDisplay(List<String> headers, PrintStream output) {
        this(headers, output, TerminalStyle.plain());
    }

    public ResultDisplay(List<String> headers, PrintStream output, TerminalStyle style) {
        this.headers = headers;
        this.output = output;
        this.style = style;
    }

    /** Adds the current row, flushing an already full presentation page. */
    public void add(ResultCursor cursor) {
        if (page.size() == PAGE_ROWS) {
            printPage();
            page.clear();
        }
        var row = new ArrayList<String>(headers.size());
        for (int column = 0; column < headers.size(); column++) {
            row.add(TableFormatter.formatCell(cursor.value(column)));
        }
        page.add(row);
        rowCount++;
    }

    /** Prints the final page and its total only when the caller completes the query. */
    public void finish() {
        printPage();
        if (!headers.isEmpty()) {
            output.println(style.dim(rowCount + (rowCount == 1 ? " row" : " rows")));
        }
    }

    private void printPage() {
        output.print(TableFormatter.formatPage(headers, page, style));
        if (output.checkError()) throw new IllegalStateException("Failed to write query results");
    }
}
