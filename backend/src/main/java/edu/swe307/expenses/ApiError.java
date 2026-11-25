package edu.swe307.expenses;

import org.springframework.http.HttpStatus;

final class ApiError extends RuntimeException {
    final HttpStatus status;

    ApiError(HttpStatus status, String message) {
        super(message);
        this.status = status;
    }
}
