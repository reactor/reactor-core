/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package io.micrometer.scopedvalue;

import org.assertj.core.util.VisibleForTesting;

// NOTE: This is a copy from the context-propagation library. Any changes should be
// considered in the upstream first. Please keep in sync.

/**
 * Thread-local storage for the current value in scope for the current Thread.
 */
public class ScopeHolder {

    private static final ThreadLocal<Scope> SCOPE = new ThreadLocal<>();

    public static ScopedValue currentValue() {
        Scope scope = SCOPE.get();
        return scope == null ? null : scope.scopedValue;
    }

    public static Scope get() {
        return SCOPE.get();
    }

    static void set(Scope scope) {
        SCOPE.set(scope);
    }

    @VisibleForTesting
    public static void remove() {
        SCOPE.remove();
    }

}
