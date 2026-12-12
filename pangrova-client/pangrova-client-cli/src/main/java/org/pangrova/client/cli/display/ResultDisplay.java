package org.pangrova.client.cli.display;

import org.pangrova.transport.client.ResultCursor;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;

/**
 * Bounded query row presentation. Owns the header snapshot and buffered formatted rows,
 * but borrows the cursor and output for each call; their lifecycle remains with the shell.
 */
public final class ResultDisplay {
    public static final int PAGE_ROWS = 128;

    private final List<String> headers;
    private final TerminalStyle style;
    private final List<List<String>> page = new ArrayList<>(PAGE_ROWS);
    private long rowCount;

    ResultDisplay(List<String> headers) {
        this(headers, TerminalStyle.plain());
    }

    public ResultDisplay(List<String> headers, TerminalStyle style) {
        this.headers = List.copyOf(headers);
        this.style = style;
    }

    /** Adds the current row, flushing an already full presentation page. */
    public void add(ResultCursor cursor, PrintStream output) {
        if (page.size() == PAGE_ROWS) {
            printPage(output);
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
    public void finish(PrintStream output) {
        printPage(output);
        if (!headers.isEmpty()) {
            output.println(style.dim(rowCount + (rowCount == 1 ? " row" : " rows")));
        }
    }

    private void printPage(PrintStream output) {
        output.print(TableFormatter.formatPage(headers, page, style));
        if (output.checkError()) throw new IllegalStateException("Failed to write query results");
    }
}
