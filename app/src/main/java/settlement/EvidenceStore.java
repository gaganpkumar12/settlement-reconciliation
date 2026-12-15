package settlement;

import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.*;
import software.amazon.awssdk.services.s3.model.*;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;

interface EvidenceStore extends AutoCloseable {
    int MAX_BYTES = 32 * 1024 * 1024;
    record Ref(String bucket, String key, String version, String sha256, long byteLength) {}
    Ref put(String cell, byte[] data) throws IOException;
    byte[] get(Ref ref) throws IOException;
    List<Ref> list(String cell) throws IOException;
    default java.net.URI objectUrl(Ref ref) throws IOException {
        throw new DomainError(422,"ROW_ONLY","The local archive exposes verified row downloads");
    }
    final class Corrupt extends IOException { Corrupt(String message) { super(message); } }
    @Override default void close() {}

    static String key(String cell, String sha) { return Source.requireId(cell) + "/raw/" + sha; }
    static byte[] verified(Ref ref, byte[] bytes) throws IOException {
        if (bytes.length != ref.byteLength() || !Json.sha(bytes).equals(ref.sha256()))
            throw new Corrupt("Evidence length or SHA-256 does not match the manifest");
        return bytes;
    }

    final class Local implements EvidenceStore {
        private final Path root;
        Local(Path root) { this.root = root.toAbsolutePath().normalize(); }

        @Override public Ref put(String cell, byte[] data) throws IOException {
            String sha = Json.sha(data);
            String key = EvidenceStore.key(cell,sha);
            Path path = root.resolve(key);
            Files.createDirectories(path.getParent());
            Path temporary = Files.createTempFile(path.getParent(),"upload-",".tmp");
            try {
                Files.write(temporary,data);
                try (var channel = java.nio.channels.FileChannel.open(temporary,StandardOpenOption.WRITE)) { channel.force(true); }
                try { Files.createLink(path,temporary); }
                catch (FileAlreadyExistsException ignored) { /* compare the archived bytes below */ }
            } finally { Files.deleteIfExists(temporary); }
            Ref ref = new Ref("local",key,sha,sha,data.length);
            get(ref);
            return ref;
        }

        @Override public byte[] get(Ref ref) throws IOException {
            Path file = root.resolve(ref.key()).normalize();
            if (!file.startsWith(root) || !"local".equals(ref.bucket()) || !ref.sha256().equals(ref.version()) ||
                !file.getFileName().toString().equals(ref.sha256()))
                throw new IOException("Invalid local evidence locator");
            if (ref.byteLength() > MAX_BYTES || Files.size(file) != ref.byteLength())
                throw new Corrupt("Invalid evidence size");
            return verified(ref,Files.readAllBytes(file));
        }

        @Override public List<Ref> list(String cell) throws IOException {
            Path dir = root.resolve(Source.requireId(cell)).resolve("raw");
            if (!Files.isDirectory(dir)) return List.of();
            try (Stream<Path> files = Files.list(dir)) {
                List<Ref> refs = new ArrayList<>();
                for (Path path : files.filter(Files::isRegularFile).sorted().toList()) {
                    String hash = path.getFileName().toString();
                    if (hash.matches("[a-f0-9]{64}"))
                        refs.add(new Ref("local",EvidenceStore.key(cell,hash),hash,hash,Files.size(path)));
                }
                return refs;
            }
        }
    }

    final class S3 implements EvidenceStore {
        private final S3Client client;
        private final String bucket;
        private final software.amazon.awssdk.services.s3.presigner.S3Presigner signer;
        S3(S3Client client, software.amazon.awssdk.services.s3.presigner.S3Presigner signer, String bucket) {
            this.client = client;
            this.signer = signer;
            this.bucket = bucket;
        }

        @Override public Ref put(String cell, byte[] data) throws IOException {
            String sha = Json.sha(data);
            String key = EvidenceStore.key(cell,sha);
            String version;
            try {
                version = client.putObject(PutObjectRequest.builder().bucket(bucket).key(key)
                    .ifNoneMatch("*").checksumSHA256(Base64.getEncoder().encodeToString(HexFormat.of().parseHex(sha)))
                    .contentType("application/octet-stream").build(),RequestBody.fromBytes(data)).versionId();
            } catch (S3Exception e) {
                if (e.statusCode() != 412) throw e;
                var head = client.headObject(r -> r.bucket(bucket).key(key));
                version = head.versionId();
                if (head.contentLength() != data.length) throw new IOException("Existing object length differs");
            }
            if (version == null || version.equals("null")) throw new IOException("Evidence bucket must have versioning enabled");
            return new Ref(bucket,key,version,sha,data.length);
        }

        @Override public byte[] get(Ref ref) throws IOException {
            if (!bucket.equals(ref.bucket()) || ref.version() == null || ref.version().equals("null") || ref.byteLength() > MAX_BYTES)
                throw new IOException("Invalid S3 evidence locator");
            try (var response = client.getObject(r -> r.bucket(bucket).key(ref.key()).versionId(ref.version()))) {
                return verified(ref,response.readNBytes(MAX_BYTES+1));
            }
        }

        @Override public java.net.URI objectUrl(Ref ref) throws IOException {
            if (!bucket.equals(ref.bucket()) || ref.version() == null || ref.version().equals("null"))
                throw new IOException("Invalid versioned object locator");
            var signed = signer.presignGetObject(r -> r.signatureDuration(java.time.Duration.ofMinutes(2))
                .getObjectRequest(o -> o.bucket(bucket).key(ref.key()).versionId(ref.version())
                    .responseContentDisposition("attachment").responseContentType("application/octet-stream")));
            return java.net.URI.create(signed.url().toExternalForm());
        }

        @Override public List<Ref> list(String cell) {
            return client.listObjectVersionsPaginator(r -> r.bucket(bucket).prefix(Source.requireId(cell)+"/raw/"))
                .versions().stream().filter(v -> v.key().substring(v.key().lastIndexOf('/')+1).matches("[a-f0-9]{64}"))
                .map(v -> new Ref(bucket,v.key(),v.versionId(),v.key().substring(v.key().lastIndexOf('/')+1),v.size()))
                .toList();
        }
        @Override public void close() { signer.close(); client.close(); }
    }
}
