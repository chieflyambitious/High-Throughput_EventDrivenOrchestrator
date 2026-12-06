package com.orchestrator.backpressure;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AdaptiveBackpressureControllerTest {

    private KafkaListenerEndpointRegistry registry;
    private MessageListenerContainer container;
    private AdaptiveBackpressureController controller;

    @BeforeEach
    void setUp() {
        registry = mock(KafkaListenerEndpointRegistry.class);
        container = mock(MessageListenerContainer.class);
        when(registry.getListenerContainer(AdaptiveBackpressureController.LISTENER_ID))
                .thenReturn(container);

        controller = new AdaptiveBackpressureController(
                registry,
                new SimpleMeterRegistry(),
                4,
                20,
                10,
                0.80,
                0.40,
                150L
        );
    }

    @Test
    void pausesAtHighWatermarkAndResumesAtLowWatermark() {
        when(container.isContainerPaused()).thenReturn(false);
        for (int i = 0; i < 8; i++) {
            controller.acquireSlot();
        }

        assertTrue(controller.isPaused());
        verify(container, times(1)).pause();

        when(container.isContainerPaused()).thenReturn(true);
        for (int i = 0; i < 6; i++) {
            controller.releaseSlot(50L, true);
        }

        assertFalse(controller.isPaused());
        verify(container, times(1)).resume();
    }

    @Test
    void decreasesConcurrencyOnFailureAndIncreasesOnHealthyCompletion() {
        int initial = controller.getConcurrencyLimit();
        controller.acquireSlot();
        controller.releaseSlot(200L, false);
        assertEquals(initial / 2, controller.getConcurrencyLimit());

        controller.acquireSlot();
        controller.releaseSlot(40L, true);
        assertEquals((initial / 2) + 1, controller.getConcurrencyLimit());
    }
}
