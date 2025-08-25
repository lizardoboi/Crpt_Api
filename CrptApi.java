import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Version;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Single-file implementation of a thread-safe CRPT (Честный знак) API client with blocking rate limiting.
 * Java 11 compatible.
 *
 * Usage example:
 *
 *   CrptApi api = new CrptApi.Builder(TimeUnit.MINUTES, 100)
 *       .baseUri(URI.create("https://ismp.crpt.ru"))                  // default
 *       .connectTimeout(Duration.ofSeconds(10))
 *       .requestTimeout(Duration.ofSeconds(30))
 *       .authHeader("Authorization", "Bearer <token>")               // optional
 *       // .signatureInQuery("signature")                            // or pass signature as query parameter
 *       // .signatureInBody("signature")                             // or embed signature into JSON body
 *       .build();
 *
 *   CrptApi.Document doc = new CrptApi.Document()
 *       .setDescription(new CrptApi.Document.Description().setParticipantInn("string"))
 *       .setDocId("string")
 *       .setDocStatus("string")
 *       .setDocType("LP_INTRODUCE_GOODS")
 *       .setImportRequest(true)
 *       .setOwnerInn("string")
 *       .setParticipantInn("string")
 *       .setProducerInn("string")
 *       .setProductionDate("2020-01-23")
 *       .setProductionType("string")
 *       .addProduct(new CrptApi.Document.Product()
 *           .setCertificateDocument("string")
 *           .setCertificateDocumentDate("2020-01-23")
 *           .setCertificateDocumentNumber("string")
 *           .setOwnerInn("string")
 *           .setProducerInn("string")
 *           .setProductionDate("2020-01-23")
 *           .setTnvedCode("string")
 *           .setUitCode("string")
 *           .setUituCode("string"))
 *       .setRegDate("2020-01-23")
 *       .setRegNumber("string");
 *
 *   HttpResponse<String> resp = api.createDocument(doc, "<signature>");
 *   System.out.println(resp.statusCode());
 *   System.out.println(resp.body());
 */
public final class CrptApi {

    /** Default base URI of CRPT production contour. */
    public static final URI DEFAULT_BASE_URI = URI.create("https://ismp.crpt.ru");

    /** Default endpoint path for document creation. */
    public static final String CREATE_DOCUMENT_PATH = "/api/v3/lk/documents/create";

    private final HttpClient http;
    private final URI baseUri;
    private final Duration requestTimeout;
    private final Header authHeader;
    private final SignatureInjector signatureInjector;
    private final RateLimiter rateLimiter;

    private CrptApi(Builder b) {
        this.http = b.http != null ? b.http : HttpClient.newBuilder()
                .version(Version.HTTP_2)
                .connectTimeout(b.connectTimeout != null ? b.connectTimeout : Duration.ofSeconds(10))
                .build();
        this.baseUri = b.baseUri != null ? b.baseUri : DEFAULT_BASE_URI;
        this.requestTimeout = b.requestTimeout != null ? b.requestTimeout : Duration.ofSeconds(30);
        this.authHeader = b.authHeader;
        this.signatureInjector = b.signatureInjector != null ? b.signatureInjector : SignatureInjector.header("Signature");
        this.rateLimiter = new RateLimiter(b.timeUnit, b.requestLimit);
    }

    public HttpResponse<String> createDocument(Document document, String signature)
            throws IOException, InterruptedException {
        Objects.requireNonNull(document, "document");
        Objects.requireNonNull(signature, "signature");

        rateLimiter.acquire();

        String json = document.toJson(signatureInjector.embedInBody() ? Optional.of(signature) : Optional.empty());

        URI uri = signatureInjector.appendSignatureQueryIfNeeded(baseUri.resolve(CREATE_DOCUMENT_PATH), signature);

        HttpRequest.Builder req = HttpRequest.newBuilder()
                .uri(uri)
                .timeout(requestTimeout)
                .header("Content-Type", "application/json");

        if (authHeader != null) {
            req.header(authHeader.name, authHeader.value);
        }
        signatureInjector.applyHeaderIfNeeded(req, signature);

        HttpRequest request = req.POST(HttpRequest.BodyPublishers.ofString(json)).build();

        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    /* ========================== Builder & Config ========================== */

    public static final class Builder {
        private final TimeUnit timeUnit;
        private final int requestLimit;

        private HttpClient http;
        private URI baseUri = DEFAULT_BASE_URI;
        private Duration connectTimeout = Duration.ofSeconds(10);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private Header authHeader;
        private SignatureInjector signatureInjector;

        public Builder(TimeUnit timeUnit, int requestLimit) {
            if (timeUnit == null) throw new IllegalArgumentException("timeUnit must not be null");
            if (requestLimit <= 0) throw new IllegalArgumentException("requestLimit must be > 0");
            this.timeUnit = timeUnit;
            this.requestLimit = requestLimit;
        }

        public Builder httpClient(HttpClient httpClient) {
            this.http = httpClient;
            return this;
        }

        public Builder baseUri(URI baseUri) {
            this.baseUri = baseUri;
            return this;
        }

        public Builder connectTimeout(Duration timeout) {
            this.connectTimeout = timeout;
            return this;
        }

        public Builder requestTimeout(Duration timeout) {
            this.requestTimeout = timeout;
            return this;
        }

        public Builder authHeader(String name, String value) {
            this.authHeader = new Header(name, value);
            return this;
        }

        public Builder signatureInHeader(String headerName) {
            this.signatureInjector = SignatureInjector.header(headerName);
            return this;
        }

        public Builder signatureInQuery(String paramName) {
            this.signatureInjector = SignatureInjector.query(paramName);
            return this;
        }

        public Builder signatureInBody(String fieldName) {
            this.signatureInjector = SignatureInjector.body(fieldName);
            return this;
        }

        public CrptApi build() {
            return new CrptApi(this);
        }
    }

    private static final class Header {
        final String name;
        final String value;
        Header(String name, String value) {
            this.name = Objects.requireNonNull(name);
            this.value = Objects.requireNonNull(value);
        }
    }

    /* ========================== Rate Limiter ========================== */

    private static final class RateLimiter {
        private final long windowNanos;
        private final int limit;
        private final Deque<Long> timestamps = new ArrayDeque<>();
        private final ReentrantLock lock = new ReentrantLock(true);
        private final Condition slotOpened = lock.newCondition();

        RateLimiter(TimeUnit unit, int limit) {
            this.windowNanos = unit.toNanos(1);
            this.limit = limit;
        }

        void acquire() throws InterruptedException {
            lock.lock();
            try {
                for (;;) {
                    final long now = System.nanoTime();
                    evictExpired(now);
                    if (timestamps.size() < limit) {
                        timestamps.addLast(now);
                        slotOpened.signalAll();
                        return;
                    }
                    long oldest = timestamps.peekFirst();
                    long waitNanos = (oldest + windowNanos) - now;
                    if (waitNanos > 0L) {
                        slotOpened.awaitNanos(waitNanos);
                    } else {
                        evictExpired(System.nanoTime());
                    }
                }
            } finally {
                lock.unlock();
            }
        }

        private void evictExpired(long now) {
            long threshold = now - windowNanos;
            while (!timestamps.isEmpty() && timestamps.peekFirst() <= threshold) {
                timestamps.removeFirst();
            }
        }
    }

    /* ========================== Signature injection strategy ========================== */

    private interface SignatureInjector {
        void applyHeaderIfNeeded(HttpRequest.Builder req, String signature);
        URI appendSignatureQueryIfNeeded(URI uri, String signature);
        boolean embedInBody();
        String bodyFieldName();

        static SignatureInjector header(String headerName) {
            return new SignatureInjector() {
                @Override public void applyHeaderIfNeeded(HttpRequest.Builder req, String signature) {
                    req.header(headerName, signature);
                }
                @Override public URI appendSignatureQueryIfNeeded(URI uri, String signature) { return uri; }
                @Override public boolean embedInBody() { return false; }
                @Override public String bodyFieldName() { return null; }
            };
        }

        static SignatureInjector query(String paramName) {
            return new SignatureInjector() {
                @Override public void applyHeaderIfNeeded(HttpRequest.Builder req, String signature) { /* no-op */ }
                @Override public URI appendSignatureQueryIfNeeded(URI uri, String signature) {
                    String sep = uri.toString().contains("?") ? "&" : "?";
                    return URI.create(uri.toString() + sep + paramName + "=" + Url.encode(signature));
                }
                @Override public boolean embedInBody() { return false; }
                @Override public String bodyFieldName() { return null; }
            };
        }

        static SignatureInjector body(String fieldName) {
            return new SignatureInjector() {
                @Override public void applyHeaderIfNeeded(HttpRequest.Builder req, String signature) { /* no-op */ }
                @Override public URI appendSignatureQueryIfNeeded(URI uri, String signature) { return uri; }
                @Override public boolean embedInBody() { return true; }
                @Override public String bodyFieldName() { return fieldName; }
            };
        }
    }

    /* ========================== Models ========================== */

    public static final class Document {
        private Description description;
        private String doc_id;
        private String doc_status;
        private String doc_type = "LP_INTRODUCE_GOODS";
        private Boolean importRequest;
        private String owner_inn;
        private String participant_inn;
        private String producer_inn;
        private String production_date;
        private String production_type;
        private final java.util.List<Product> products = new java.util.ArrayList<>();
        private String reg_date;                // "YYYY-MM-DD"
        private String reg_number;              // "string"

        public static final class Description {
            private String participantInn;
            public String getParticipantInn() { return participantInn; }
            public Description setParticipantInn(String participantInn) { this.participantInn = participantInn; return this; }
            private String toJson() {
                StringBuilder sb = new StringBuilder();
                sb.append('{');
                Json.kv(sb, "participantInn", participantInn, true);
                sb.append('}');
                return sb.toString();
            }
        }

        public static final class Product {
            private String certificate_document;
            private String certificate_document_date;
            private String certificate_document_number;
            private String owner_inn;
            private String producer_inn;
            private String production_date;
            private String tnved_code;
            private String uit_code;
            private String uitu_code;

            public Product setCertificateDocument(String v) { this.certificate_document = v; return this; }
            public Product setCertificateDocumentDate(String v) { this.certificate_document_date = v; return this; }
            public Product setCertificateDocumentNumber(String v) { this.certificate_document_number = v; return this; }
            public Product setOwnerInn(String v) { this.owner_inn = v; return this; }
            public Product setProducerInn(String v) { this.producer_inn = v; return this; }
            public Product setProductionDate(String v) { this.production_date = v; return this; }
            public Product setTnvedCode(String v) { this.tnved_code = v; return this; }
            public Product setUitCode(String v) { this.uit_code = v; return this; }
            public Product setUituCode(String v) { this.uitu_code = v; return this; }

            private String toJson() {
                StringBuilder sb = new StringBuilder();
                sb.append('{');
                Json.kv(sb, "certificate_document", certificate_document, false);
                Json.kv(sb, "certificate_document_date", certificate_document_date, false);
                Json.kv(sb, "certificate_document_number", certificate_document_number, false);
                Json.kv(sb, "owner_inn", owner_inn, false);
                Json.kv(sb, "producer_inn", producer_inn, false);
                Json.kv(sb, "production_date", production_date, false);
                Json.kv(sb, "tnved_code", tnved_code, false);
                Json.kv(sb, "uit_code", uit_code, false);
                Json.kv(sb, "uitu_code", uitu_code, true);
                sb.append('}');
                return sb.toString();
            }
        }

        // ----- fluent setters -----
        public Description getDescription() { return description; }
        public Document setDescription(Description description) { this.description = description; return this; }
        public Document setDocId(String v) { this.doc_id = v; return this; }
        public Document setDocStatus(String v) { this.doc_status = v; return this; }
        public Document setDocType(String v) { this.doc_type = v; return this; }
        public Document setImportRequest(Boolean v) { this.importRequest = v; return this; }
        public Document setOwnerInn(String v) { this.owner_inn = v; return this; }
        public Document setParticipantInn(String v) { this.participant_inn = v; return this; }
        public Document setProducerInn(String v) { this.producer_inn = v; return this; }
        public Document setProductionDate(String v) { this.production_date = v; return this; }
        public Document setProductionType(String v) { this.production_type = v; return this; }
        public Document addProduct(Product p) { this.products.add(Objects.requireNonNull(p)); return this; }
        public Document setRegDate(String v) { this.reg_date = v; return this; }
        public Document setRegNumber(String v) { this.reg_number = v; return this; }

        private String toJson(Optional<String> signatureIfEmbedded) {
            StringBuilder sb = new StringBuilder();
            sb.append('{');

            if (signatureIfEmbedded.isPresent()) {
                Json.kv(sb, SignatureInjectorBodyFieldNameHolder.get(), signatureIfEmbedded.get(), false);
            }

            if (description != null) {
                Json.kvRaw(sb, "description", description.toJson(), false);
            }
            Json.kv(sb, "doc_id", doc_id, false);
            Json.kv(sb, "doc_status", doc_status, false);
            Json.kv(sb, "doc_type", doc_type, false);
            if (importRequest != null) {
                Json.kvRaw(sb, "importRequest", String.valueOf(importRequest), false);
            }
            Json.kv(sb, "owner_inn", owner_inn, false);
            Json.kv(sb, "participant_inn", participant_inn, false);
            Json.kv(sb, "producer_inn", producer_inn, false);
            Json.kv(sb, "production_date", production_date, false);
            Json.kv(sb, "production_type", production_type, false);

            // products array
            sb.append("\"products\":");
            sb.append('[');
            for (int i = 0; i < products.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append(products.get(i).toJson());
            }
            sb.append(')');
            int last = sb.length() - 1;
            if (last >= 0 && sb.charAt(last) == ')') {
                sb.setCharAt(last, ']');
            }
            sb.append(',');

            Json.kv(sb, "reg_date", reg_date, false);
            Json.kv(sb, "reg_number", reg_number, true);
            sb.append('}');
            return sb.toString();
        }

        private static final class SignatureInjectorBodyFieldNameHolder {
            private static final ThreadLocal<String> NAME = new ThreadLocal<>();
            static void set(String name) { NAME.set(name); }
            static String get() { return NAME.get(); }
            static void clear() { NAME.remove(); }
        }
    }

    private static final class Json {
        static void kv(StringBuilder sb, String name, String value, boolean last) {
            if (value == null) return;
            quoteName(sb, name).append(':');
            quote(sb, value);
            if (!last) sb.append(',');
        }
        static void kvRaw(StringBuilder sb, String name, String rawValue, boolean last) {
            if (rawValue == null) return;
            quoteName(sb, name).append(':').append(rawValue);
            if (!last) sb.append(',');
        }
        static StringBuilder quoteName(StringBuilder sb, String name) {
            sb.append('"').append(escape(name)).append('"');
            return sb;
        }
        static void quote(StringBuilder sb, String s) {
            sb.append('"').append(escape(s)).append('"');
        }
        static String escape(String s) {
            if (s == null) return "";
            StringBuilder out = new StringBuilder();
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                switch (c) {
                    case '"': out.append("\\\""); break;
                    case '\\': out.append("\\\\"); break;
                    case '\b': out.append("\\b"); break;
                    case '\f': out.append("\\f"); break;
                    case '\n': out.append("\\n"); break;
                    case '\r': out.append("\\r"); break;
                    case '\t': out.append("\\t"); break;
                    default:
                        if (c < 0x20) out.append(String.format("\\u%04x", (int)c));
                        else out.append(c);
                }
            }
            return out.toString();
        }
    }

    private static final class Url {
        static String encode(String s) {
            try {
                return java.net.URLEncoder.encode(s, java.nio.charset.StandardCharsets.UTF_8.name());
            } catch (Exception e) {
                throw new IllegalArgumentException("Unable to URL-encode signature", e);
            }
        }
    }

    private static final class SignatureInjectorBody extends CrptApi.SignatureInjector {
        private SignatureInjectorBody() {}
        @Override public void applyHeaderIfNeeded(HttpRequest.Builder req, String signature) {}
        @Override public URI appendSignatureQueryIfNeeded(URI uri, String signature) { return uri; }
        @Override public boolean embedInBody() { return true; }
        @Override public String bodyFieldName() { return "signature"; }
    }

    private static abstract class SignatureInjectorBase implements SignatureInjector {
        @Override public void applyHeaderIfNeeded(HttpRequest.Builder req, String signature) { }
        @Override public URI appendSignatureQueryIfNeeded(URI uri, String signature) { return uri; }
        @Override public boolean embedInBody() { return false; }
        @Override public String bodyFieldName() { return null; }
    }

    private static SignatureInjector SignatureInjector_body(String fieldName) {
        return new SignatureInjector() {
            @Override public void applyHeaderIfNeeded(HttpRequest.Builder req, String signature) {}
            @Override public URI appendSignatureQueryIfNeeded(URI uri, String signature) { return uri; }
            @Override public boolean embedInBody() { return true; }
            @Override public String bodyFieldName() { return fieldName; }
        };
    }

    private static final class SignatureInjectorFactory {
        static SignatureInjector header(String header) { return SignatureInjector.header(header); }
        static SignatureInjector query(String param) { return SignatureInjector.query(param); }
        static SignatureInjector body(String field) { return SignatureInjector_body(field); }
    }

    private HttpResponse<String> sendWithBodySignature(Document document, String signature)
            throws IOException, InterruptedException {
        return null;
    }


    @Override
    public String toString() {
        return "CrptApi{baseUri=" + baseUri + ", requestTimeout=" + requestTimeout +
                ", rateLimit=" + rateLimiter.limit + "/" + TimeUnit.NANOSECONDS.toSeconds(rateLimiter.windowNanos) + "s}";
    }

    public HttpResponse<String> createDocumentSafe(Document document, String signature)
            throws IOException, InterruptedException {
        return createDocument(document, signature);
    }

    /* ========================== Convenience factory ========================== */

    /** Backward-compatible ctor: default base URI and timeouts. */
    public CrptApi(TimeUnit timeUnit, int requestLimit) {
        this(new Builder(timeUnit, requestLimit).build());
    }
}
