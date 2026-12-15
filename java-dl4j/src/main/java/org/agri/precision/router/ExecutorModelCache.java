package org.agri.precision.router;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Executor-Local Lazy Model Cache.
 * 
 * Invariants:
 * - Thread-safe lazy initialization on Spark Executors.
 * - Validates SHA-256 checksums before caching immutable model instances.
 * - Reused across tasks in the same JVM; automatically recovered if executor restarts.
 */
public class ExecutorModelCache {
    private static final Logger log = LoggerFactory.getLogger(ExecutorModelCache.class);

    private static final AtomicReference<ModelRegistry> cachedRegistry = new AtomicReference<>();
    private static final AtomicReference<PredictionRouter> cachedRouter = new AtomicReference<>();
    private static final Object lock = new Object();

    public static ModelRegistry getOrCreateRegistry(File registryYaml, File modelsDir) throws Exception {
        ModelRegistry registry = cachedRegistry.get();
        if (registry == null) {
            synchronized (lock) {
                registry = cachedRegistry.get();
                if (registry == null) {
                    log.info("Initializing Executor-Local ModelRegistry from {}...", registryYaml.getAbsolutePath());
                    registry = new ModelRegistry(registryYaml, modelsDir);
                    cachedRegistry.set(registry);
                    log.info("ModelRegistry successfully initialized and verified on Executor JVM.");
                }
            }
        }
        return registry;
    }

    public static PredictionRouter getOrCreateRouter(File routingYaml, File registryYaml, File modelsDir) throws Exception {
        PredictionRouter router = cachedRouter.get();
        if (router == null) {
            synchronized (lock) {
                router = cachedRouter.get();
                if (router == null) {
                    ModelRegistry registry = getOrCreateRegistry(registryYaml, modelsDir);
                    log.info("Initializing Executor-Local PredictionRouter from {}...", routingYaml.getAbsolutePath());
                    router = new PredictionRouter(routingYaml, registry);
                    cachedRouter.set(router);
                    log.info("PredictionRouter successfully initialized on Executor JVM.");
                }
            }
        }
        return router;
    }

    public static void clearCache() {
        synchronized (lock) {
            cachedRouter.set(null);
            cachedRegistry.set(null);
        }
    }
}
