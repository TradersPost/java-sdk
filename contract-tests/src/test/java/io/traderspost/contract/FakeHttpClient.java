package io.traderspost.contract;

import java.io.IOException;
import java.net.Authenticator;
import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;

/**
 * An {@code HttpClient} that answers what a test queued, and records the requests it was asked to send: the seam a user of the
 * SDK has to test code without a network. The last answer is repeated once the queue is down to it.
 */
final class FakeHttpClient extends HttpClient {
    final List<HttpRequest> requests = new ArrayList<>();
    private final Deque<Object> answers = new ArrayDeque<>();

    /** Queues an answer: {@code headers} are name, value, name, value... */
    FakeHttpClient answer(int status, String body, String... headers) {
        answers.add(new Object[] {status, body, headers});
        return this;
    }

    /**
     * Queues an answer whose headers arrive and whose body then never does, until the client closes it: the read ends with an
     * {@code IOException} ({@code failsWhenClosed}) or, as some streams do, quietly with the end of the data.
     */
    FakeHttpClient stalledBody(int status, boolean failsWhenClosed, String... headers) {
        answers.add(new Object[] {status, new StalledStream(failsWhenClosed, reading), headers});
        return this;
    }

    /** Queues an answer whose body arrives and is never ended: once closed it fails ({@code failsWhenClosed}) or reads as ended. */
    FakeHttpClient unendedBody(int status, String body, boolean failsWhenClosed) {
        answers.add(new Object[] {status, new java.io.SequenceInputStream(
            new java.io.ByteArrayInputStream(body.getBytes(java.nio.charset.StandardCharsets.UTF_8)), new StalledStream(failsWhenClosed, reading)), new String[0]});
        return this;
    }

    /** Queues an answer whose headers arrive and whose body then breaks, as a connection reset in the middle of it does. */
    FakeHttpClient brokenBody(int status, IOException failure, String... headers) {
        answers.add(new Object[] {status, new java.io.InputStream() {
            @Override
            public int read() throws IOException {
                throw failure;
            }
        }, headers});
        return this;
    }

    /** Counted down when the client has begun to read a body that stalls. */
    final java.util.concurrent.CountDownLatch reading = new java.util.concurrent.CountDownLatch(1);

    /** Queues a body that never comes and that no interrupt ends, only a close: JDK 11's own response stream does that. */
    FakeHttpClient deafBody(int status) {
        answers.add(new Object[] {status, new java.io.InputStream() {
            private final java.util.concurrent.CountDownLatch closed = new java.util.concurrent.CountDownLatch(1);

            @Override
            public int read() throws IOException {
                reading.countDown();
                while (true) {
                    try {
                        closed.await();
                        throw new IOException("closed");
                    } catch (InterruptedException swallowed) {
                        // As the stream of JDK 11 does.
                    }
                }
            }

            @Override
            public void close() {
                closed.countDown();
            }
        }, new String[0]});
        return this;
    }

    /** A body that blocks until it is closed. */
    private static final class StalledStream extends java.io.InputStream {
        private final java.util.concurrent.CountDownLatch closed = new java.util.concurrent.CountDownLatch(1);
        private final boolean failsWhenClosed;

        private final java.util.concurrent.CountDownLatch reading;

        StalledStream(boolean failsWhenClosed, java.util.concurrent.CountDownLatch reading) {
            this.failsWhenClosed = failsWhenClosed;
            this.reading = reading;
        }

        @Override
        public int read() throws IOException {
            reading.countDown();
            try {
                if (!closed.await(30, java.util.concurrent.TimeUnit.SECONDS)) {
                    throw new IOException("the test's stalled body was never closed");
                }
            } catch (InterruptedException interrupted) {
                throw new IOException(interrupted);
            }
            if (failsWhenClosed) {
                throw new IOException("closed");
            }
            return -1;
        }

        @Override
        public void close() {
            closed.countDown();
        }
    }

    /** Queues a call that never gets its answer: it waits until the thread is interrupted (or until the test ends). */
    FakeHttpClient hang() {
        answers.add(new java.util.concurrent.CountDownLatch(1));
        return this;
    }

    /** Queues a RuntimeException or an Error thrown out of the send. */
    FakeHttpClient raise(Throwable unchecked) {
        answers.add(unchecked);
        return this;
    }

    /** Queues an interrupt that comes once the request is on its way. */
    FakeHttpClient interrupted() {
        answers.add(new InterruptedException("interrupted while waiting for the answer"));
        return this;
    }

    /** Queues a failure to get any answer. */
    FakeHttpClient fail(IOException failure) {
        answers.add(failure);
        return this;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler) throws IOException, InterruptedException {
        requests.add(request);
        Object next = answers.size() > 1 ? answers.poll() : answers.peek();
        if (next instanceof RuntimeException) {
            throw (RuntimeException) next;
        }
        if (next instanceof Error) {
            throw (Error) next;
        }
        if (next instanceof InterruptedException) {
            throw (InterruptedException) next;
        }
        if (next instanceof IOException) {
            throw (IOException) next;
        }
        if (next instanceof java.util.concurrent.CountDownLatch) {
            ((java.util.concurrent.CountDownLatch) next).await();
            throw new IOException("released");
        }
        Object[] answer = (Object[]) next;
        int status = (Integer) answer[0];
        String[] pairs = (String[]) answer[2];
        java.util.Map<String, List<String>> map = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (int i = 0; i < pairs.length; i += 2) {
            map.computeIfAbsent(pairs[i], key -> new ArrayList<>()).add(pairs[i + 1]);
        }
        HttpHeaders headers = HttpHeaders.of(map, (name, value) -> true);

        if (answer[1] instanceof java.io.InputStream) {
            return respond(request, status, headers, (T) answer[1]);
        }
        HttpResponse.BodySubscriber<T> subscriber = handler.apply(new HttpResponse.ResponseInfo() {
            @Override
            public int statusCode() {
                return status;
            }

            @Override
            public HttpHeaders headers() {
                return headers;
            }

            @Override
            public Version version() {
                return Version.HTTP_1_1;
            }
        });
        subscriber.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {
            }

            @Override
            public void cancel() {
            }
        });
        subscriber.onNext(List.of(ByteBuffer.wrap(((String) answer[1]).getBytes(StandardCharsets.UTF_8))));
        subscriber.onComplete();
        return respond(request, status, headers, subscriber.getBody().toCompletableFuture().join());
    }

    private static <T> HttpResponse<T> respond(HttpRequest request, int status, HttpHeaders headers, T body) {
        return new HttpResponse<T>() {
            @Override
            public int statusCode() {
                return status;
            }

            @Override
            public HttpRequest request() {
                return request;
            }

            @Override
            public Optional<HttpResponse<T>> previousResponse() {
                return Optional.empty();
            }

            @Override
            public HttpHeaders headers() {
                return headers;
            }

            @Override
            public T body() {
                return body;
            }

            @Override
            public Optional<SSLSession> sslSession() {
                return Optional.empty();
            }

            @Override
            public URI uri() {
                return request.uri();
            }

            @Override
            public Version version() {
                return Version.HTTP_1_1;
            }
        };
    }

    @Override
    public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler) {
        throw new UnsupportedOperationException();
    }

    @Override
    public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler, HttpResponse.PushPromiseHandler<T> pushPromiseHandler) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Optional<CookieHandler> cookieHandler() {
        return Optional.empty();
    }

    @Override
    public Optional<Duration> connectTimeout() {
        return Optional.empty();
    }

    @Override
    public Redirect followRedirects() {
        return Redirect.NEVER;
    }

    @Override
    public Optional<ProxySelector> proxy() {
        return Optional.empty();
    }

    @Override
    public SSLContext sslContext() {
        return null;
    }

    @Override
    public SSLParameters sslParameters() {
        return new SSLParameters();
    }

    @Override
    public Optional<Authenticator> authenticator() {
        return Optional.empty();
    }

    @Override
    public Version version() {
        return Version.HTTP_1_1;
    }

    @Override
    public Optional<Executor> executor() {
        return Optional.empty();
    }
}
