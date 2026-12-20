package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;

/**
 * Compiles every {@code java} code block of the README (and of the documentation page, when {@code -Dsnippets.files} names it), so a
 * snippet a reader copies is code that builds against this version of the SDK. A block that starts with {@code import} or declares a
 * class is compiled as it is; a block of members ({@code static ...}, {@code @Test}) as the body of a class; any other block as the
 * statements of a method, where {@code client}, {@code accountId}, {@code strategyId} and the like are in scope as the text around the
 * block says they are. Put {@code <!-- snippet:skip -->} on the line before a block that is not meant to compile.
 */
class DocSnippetsTest {
    private static final Pattern BLOCK = Pattern.compile("(<!-- snippet:skip -->\\s*\\n)?```java\\n(.*?)```", Pattern.DOTALL);

    private static final String IMPORTS = String.join("\n",
        "import static org.junit.jupiter.api.Assertions.*;", "import static org.mockito.Mockito.*;",
        "import io.traderspost.*;", "import io.traderspost.model.*;", "import io.traderspost.stream.*;",
        "import java.net.*;", "import java.net.http.*;", "import java.security.KeyStore;", "import java.security.cert.*;", "import java.io.*;",
        "import java.nio.file.*;", "import java.time.*;", "import java.util.*;", "import java.util.concurrent.*;", "import javax.net.ssl.*;",
        "import org.junit.jupiter.api.Test;");

    /** What the text around a snippet says is there: the client, ids, an order and the like. Locals of the block shadow them. */
    private static final String SCOPE = String.join("\n",
        "    TradersPostClient client; String accountId, strategyId, orderId, tradeId, subscriptionId, connectionId, key;",
        "    CreateOrderInput order; HttpClient myHttpClient; StreamSession stream; StreamEvent event; Path caFile; StreamClock fakeClock;\n    StreamEvent.OrderUpdate orderUpdate, update; StreamEvent.PositionUpdate positionUpdate; StreamEvent.Snapshot snapshot; StreamEvent.AccountStatus status;",
        "    WebSocketConnector.Connection myFakeConnection(WebSocketConnector.Handler handler) { return null; }");

    @Test
    void everyJavaSnippetOfTheDocumentationCompiles() throws IOException {
        List<String> files = new ArrayList<>(Arrays.asList(System.getProperty("snippets.files", "../README.md").split(",")));
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertTrue(compiler != null, "a JDK is needed to compile the snippets");
        List<String> problems = new ArrayList<>();
        int compiled = 0;
        for (String file : files) {
            String text = new String(Files.readAllBytes(Paths.get(file.trim())), StandardCharsets.UTF_8);
            Matcher matcher = BLOCK.matcher(text);
            int index = 0;
            while (matcher.find()) {
                index++;
                if (matcher.group(1) != null) {
                    continue;
                }
                String where = file.trim() + " java block " + index + " (line " + (text.substring(0, matcher.start(2)).split("\n", -1).length) + ")";
                compiled++;
                problems.addAll(compile(compiler, where, matcher.group(2)));
            }
        }
        assertTrue(compiled > 0, "no java block found in " + files);
        assertTrue(problems.isEmpty(), "These snippets do not compile:\n" + String.join("\n", problems));
    }

    private static List<String> compile(JavaCompiler compiler, String where, String code) throws IOException {
        String source = unit(code);
        String name = Pattern.compile("(?m)^public (?:final )?class (\\w+)").matcher(source).find()
            ? firstGroup("(?m)^public (?:final )?class (\\w+)", source) : "Snippet";
        Path out = Files.createTempDirectory("snippet");
        DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        JavaFileObject file = new SimpleJavaFileObject(URI.create("string:///" + name + ".java"), JavaFileObject.Kind.SOURCE) {
            @Override
            public CharSequence getCharContent(boolean ignoreEncodingErrors) {
                return source;
            }
        };
        boolean ok = compiler.getTask(null, null, diagnostics, Arrays.asList("-proc:none", "-Xlint:-options", "-d", out.toString()), null, Arrays.asList(file)).call();
        List<String> problems = new ArrayList<>();
        if (!ok) {
            for (Diagnostic<? extends JavaFileObject> diagnostic : diagnostics.getDiagnostics()) {
                if (diagnostic.getKind() == Diagnostic.Kind.ERROR) {
                    problems.add(where + ": " + diagnostic.getMessage(null) + "  [wrapped line " + diagnostic.getLineNumber() + "]");
                }
            }
        }
        return problems;
    }

    private static String firstGroup(String regex, String text) {
        Matcher matcher = Pattern.compile(regex).matcher(text);
        matcher.find();
        return matcher.group(1);
    }

    private static String unit(String code) {
        String trimmed = code.trim();
        if (trimmed.startsWith("import ") || Pattern.compile("(?m)^(public )?(final )?(class|interface) ").matcher(trimmed).find()) {
            return IMPORTS + "\n" + code;
        }
        String first = trimmed.replaceAll("(?m)^\\s*//.*$", "").trim();
        if (first.startsWith("static ") || first.startsWith("@") || first.startsWith("void ")) {
            return IMPORTS + "\nclass Snippet {\n" + SCOPE + "\n" + code + "\n}";
        }
        return IMPORTS + "\nclass Snippet {\n" + SCOPE + "\n    void run() throws Exception {\n" + code + "\n    }\n}";
    }
}
