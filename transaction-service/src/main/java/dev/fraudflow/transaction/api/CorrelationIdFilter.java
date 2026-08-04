package dev.fraudflow.transaction.api;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;

@Component
public class CorrelationIdFilter extends OncePerRequestFilter {

    public static final String HEADER = "X-Correlation-Id";
    public static final String ATTRIBUTE = "fraudflow.correlationId";

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        UUID correlationId;
        try {
            String supplied = request.getHeader(HEADER);
            correlationId = supplied == null || supplied.isBlank()
                    ? UUID.randomUUID() : UUID.fromString(supplied);
        } catch (IllegalArgumentException exception) {
            writeInvalidCorrelationProblem(response);
            return;
        }
        request.setAttribute(ATTRIBUTE, correlationId);
        response.setHeader(HEADER, correlationId.toString());
        MDC.put("correlationId", correlationId.toString());
        try {
            filterChain.doFilter(request, response);
        } finally {
            MDC.remove("correlationId");
        }
    }

    private static void writeInvalidCorrelationProblem(HttpServletResponse response)
            throws IOException {
        response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
        response.setHeader(HEADER, UUID.randomUUID().toString());
        response.setContentType("application/problem+json");
        response.setCharacterEncoding("UTF-8");
        response.getWriter().write("""
                {"type":"about:blank","title":"Invalid correlation ID","status":400,
                "detail":"X-Correlation-Id must be a UUID"}
                """);
    }
}
