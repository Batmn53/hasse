package com.hasse.server.api;

import com.hasse.server.config.HasseProperties;
import com.hasse.server.config.PayloadLimitValidator;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.ObjectMapper;

/**
 * Enforces configured payload size limits before full request deserialization so
 * oversized workflow definitions or run requests are rejected early without exhausting heap.
 */
@Component
public class PayloadSizeLimitFilter extends OncePerRequestFilter {

    private final HasseProperties properties;
    private final ObjectMapper objectMapper;

    public PayloadSizeLimitFilter(HasseProperties properties, ObjectMapper objectMapper) {
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        if (!"POST".equalsIgnoreCase(request.getMethod())) {
            filterChain.doFilter(request, response);
            return;
        }

        String path = request.getRequestURI();
        LimitTarget target = resolveTarget(path);
        if (target == null) {
            filterChain.doFilter(request, response);
            return;
        }

        long contentLength = request.getContentLengthLong();
        if (contentLength > target.maxBytes()) {
            writeTooLargeResponse(response, path, target.limitName(), target.maxBytes(), contentLength);
            return;
        }

        byte[] body = readBounded(request, target.maxBytes());
        if (body == null) {
            writeTooLargeResponse(response, path, target.limitName(), target.maxBytes(), (long) target.maxBytes() + 1L);
            return;
        }

        filterChain.doFilter(new CachedBodyRequestWrapper(request, body), response);
    }

    private LimitTarget resolveTarget(String path) {
        if ("/api/v1/workflows".equals(path)) {
            return new LimitTarget(
                    PayloadLimitValidator.WORKFLOW_DEFINITION_LIMIT,
                    properties.limits().maxWorkflowDefinitionBytes()
            );
        }
        if ("/api/v1/runs".equals(path)) {
            return new LimitTarget(
                    PayloadLimitValidator.RUN_INPUT_LIMIT,
                    properties.limits().maxRunInputBytes()
            );
        }
        return null;
    }

    private byte[] readBounded(HttpServletRequest request, int maxBytes) throws IOException {
        ServletInputStream inputStream = request.getInputStream();
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[4096];
        int total = 0;
        int read;
        while ((read = inputStream.read(chunk)) != -1) {
            total += read;
            if (total > maxBytes) {
                return null;
            }
            buffer.write(chunk, 0, read);
        }
        return buffer.toByteArray();
    }

    private void writeTooLargeResponse(
            HttpServletResponse response,
            String path,
            String limitName,
            int maxBytes,
            long actualBytes
    ) throws IOException {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                org.springframework.http.HttpStatusCode.valueOf(413),
                "Request payload exceeds %s (%d bytes > max %d bytes)".formatted(limitName, actualBytes, maxBytes)
        );
        problem.setTitle("Payload Limit Exceeded");
        problem.setInstance(URI.create(path));
        problem.setProperty("limitName", limitName);
        problem.setProperty("maxBytes", maxBytes);
        problem.setProperty("actualBytes", actualBytes);

        response.setStatus(413);
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.getWriter().write(objectMapper.writeValueAsString(problem));
    }

    private record LimitTarget(String limitName, int maxBytes) {
    }

    private static final class CachedBodyRequestWrapper extends HttpServletRequestWrapper {
        private final byte[] body;

        CachedBodyRequestWrapper(HttpServletRequest request, byte[] body) {
            super(request);
            this.body = body;
        }

        @Override
        public ServletInputStream getInputStream() {
            ByteArrayInputStream stream = new ByteArrayInputStream(body);
            return new ServletInputStream() {
                @Override
                public boolean isFinished() {
                    return stream.available() == 0;
                }

                @Override
                public boolean isReady() {
                    return true;
                }

                @Override
                public void setReadListener(ReadListener readListener) {
                    // Synchronous wrapper
                }

                @Override
                public int read() {
                    return stream.read();
                }
            };
        }

        @Override
        public BufferedReader getReader() {
            String encoding = getCharacterEncoding() != null ? getCharacterEncoding() : StandardCharsets.UTF_8.name();
            return new BufferedReader(new InputStreamReader(getInputStream(), java.nio.charset.Charset.forName(encoding)));
        }

        @Override
        public int getContentLength() {
            return body.length;
        }

        @Override
        public long getContentLengthLong() {
            return body.length;
        }
    }
}
