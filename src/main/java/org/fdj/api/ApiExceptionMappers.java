package org.fdj.api;

import com.mongodb.MongoException;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import org.jboss.logging.Logger;

public final class ApiExceptionMappers {
    private ApiExceptionMappers() {}

    public record Error(String code, String message) {}

    @Provider
    public static class InvalidInput implements ExceptionMapper<IllegalArgumentException> {
        @Override public Response toResponse(IllegalArgumentException e) {
            return Response.status(Response.Status.BAD_REQUEST).entity(new Error("Invalid request", e.getMessage())).build();
        }
    }

    @Provider
    public static class DatabaseUnavailable implements ExceptionMapper<MongoException> {
        @Override public Response toResponse(MongoException e) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).entity(new Error("Database unavailable", "Participation data is unavailable")).build();
        }
    }
}
