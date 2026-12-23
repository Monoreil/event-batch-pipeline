package com.monoreil.eventpipeline.web;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.servlet.FilterChain;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class CorrelationIdFilterTest {

    private final CorrelationIdFilter filter = new CorrelationIdFilter();

    @AfterEach
    void tearDown() {
        MDC.clear();
    }

    @Test
    void generatesCorrelationIdWhenHeaderMissing() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/v1/metrics/daily");
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicReference<String> traceIdInsideChain = new AtomicReference<>();
        FilterChain chain = (req, res) -> traceIdInsideChain.set(MDC.get(CorrelationIdFilter.MDC_KEY));

        filter.doFilter(request, response, chain);

        String responseHeader = response.getHeader(CorrelationIdFilter.HEADER_NAME);
        assertThat(responseHeader).isNotBlank();
        assertThat(UUID.fromString(responseHeader)).isNotNull();
        assertThat(traceIdInsideChain.get()).isEqualTo(responseHeader);
        assertThat(MDC.get(CorrelationIdFilter.MDC_KEY)).isNull();
    }

    @Test
    void reusesIncomingHeaderAndTruncatesOversizedValue() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/v1/events/dlq");
        request.addHeader(CorrelationIdFilter.HEADER_NAME, "  client-trace-123  ");
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, (req, res) -> {
            assertThat(MDC.get(CorrelationIdFilter.MDC_KEY)).isEqualTo("client-trace-123");
        });

        assertThat(response.getHeader(CorrelationIdFilter.HEADER_NAME)).isEqualTo("client-trace-123");

        MockHttpServletRequest longRequest = new MockHttpServletRequest("GET", "/x");
        longRequest.addHeader(CorrelationIdFilter.HEADER_NAME, "z".repeat(100));
        MockHttpServletResponse longResponse = new MockHttpServletResponse();
        filter.doFilter(longRequest, longResponse, (req, res) -> {
        });
        assertThat(longResponse.getHeader(CorrelationIdFilter.HEADER_NAME)).hasSize(64);

        MockHttpServletRequest blankRequest = new MockHttpServletRequest("GET", "/x");
        blankRequest.addHeader(CorrelationIdFilter.HEADER_NAME, "   ");
        MockHttpServletResponse blankResponse = new MockHttpServletResponse();
        filter.doFilter(blankRequest, blankResponse, (req, res) -> {
        });
        assertThat(blankResponse.getHeader(CorrelationIdFilter.HEADER_NAME)).isNotBlank();
    }
}
