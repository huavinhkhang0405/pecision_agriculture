package org.agri.precision.router;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class ExecutorModelCacheTest {

    private static final File REGISTRY_YAML = new File("../configs/model_registry.yaml");
    private static final File ROUTING_YAML = new File("../configs/routing.yaml");
    private static final File MODELS_DIR = new File("../models");

    @AfterEach
    public void cleanUp() {
        ExecutorModelCache.clearCache();
    }

    @Test
    @DisplayName("ExecutorModelCache: Lazy Loading and Singleton Instance Reuse")
    public void testLazyLoadingAndInstanceReuse() throws Exception {
        PredictionRouter router1 = ExecutorModelCache.getOrCreateRouter(ROUTING_YAML, REGISTRY_YAML, MODELS_DIR);
        assertNotNull(router1);

        PredictionRouter router2 = ExecutorModelCache.getOrCreateRouter(ROUTING_YAML, REGISTRY_YAML, MODELS_DIR);
        assertSame(router1, router2, "Subsequent calls on the same Executor JVM must return the exact same cached instance");
    }

    @Test
    @DisplayName("ExecutorModelCache: Thread-Safe Concurrent Access")
    public void testConcurrentAccess() throws Exception {
        int threadCount = 8;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);
        ConcurrentLinkedQueue<PredictionRouter> instances = new ConcurrentLinkedQueue<>();
        AtomicInteger errorCount = new AtomicInteger(0);

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    startLatch.await();
                    PredictionRouter r = ExecutorModelCache.getOrCreateRouter(ROUTING_YAML, REGISTRY_YAML, MODELS_DIR);
                    instances.add(r);
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        assertTrue(doneLatch.await(10, TimeUnit.SECONDS));
        executor.shutdown();

        assertEquals(0, errorCount.get(), "No thread should encounter an error during model initialization");
        assertEquals(threadCount, instances.size());

        PredictionRouter first = instances.poll();
        for (PredictionRouter r : instances) {
            assertSame(first, r, "All concurrent threads on the same Executor must receive the identical router instance");
        }
    }
}
