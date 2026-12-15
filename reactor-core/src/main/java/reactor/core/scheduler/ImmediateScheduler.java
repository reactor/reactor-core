/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

import org.jspecify.annotations.Nullable;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.Exceptions;
import reactor.core.Scannable;

/**
 * Executes tasks on the caller's thread immediately.
 * <p>
 * Use the ImmediateScheduler.instance() to get a shared, stateless instance of this scheduler.
 * This scheduler is NOT time-capable (can't schedule with delay / periodically).
 *
 * @author Stephane Maldini
 */
final class ImmediateScheduler implements Scheduler, Scannable {

    private static final ImmediateScheduler INSTANCE;

    static {
        INSTANCE = new ImmediateScheduler();
        INSTANCE.init();
    }

    public static Scheduler instance() {
        return INSTANCE;
    }
    
    private ImmediateScheduler() {
    }
    
    static final Disposable FINISHED = Disposables.disposed();
    
    @Override
    public Disposable schedule(Runnable task) {
        task.run();
        return FINISHED;
    }

    @Override
    public void dispose() {
        //NO-OP
    }


    @Override
    public @Nullable Object scanUnsafe(Attr key) {
        if (key == Attr.TERMINATED || key == Attr.CANCELLED) return isDisposed();
        if (key == Attr.NAME) return Schedulers.IMMEDIATE;

        return null;
    }

    @Override
    public Worker createWorker() {
        return new ImmediateSchedulerWorker();
    }

    static final class ImmediateSchedulerWorker implements Scheduler.Worker, Scannable {
        
        volatile boolean shutdown;

        @Override
        public Disposable schedule(Runnable task) {
            if (shutdown) {
                throw Exceptions.failWithRejected();
            }
            task.run();
            return FINISHED;
        }

        @Override
        public void dispose() {
            shutdown = true;
        }

        @Override
        public boolean isDisposed() {
            return shutdown;
        }

        @Override
        public @Nullable Object scanUnsafe(Attr key) {
            if (key == Attr.TERMINATED || key == Attr.CANCELLED) return shutdown;
            if (key == Attr.NAME) return Schedulers.IMMEDIATE + ".worker";

            return null;
        }
    }

}
