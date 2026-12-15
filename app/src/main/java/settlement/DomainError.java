package settlement;

final class DomainError extends RuntimeException {
    final int status;
    final String code;

    DomainError(int status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }
}
