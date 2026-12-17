/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package io.micrometer.scopedvalue;

import java.util.logging.Logger;

import static java.util.logging.Level.INFO;

// NOTE: This is a copy from the context-propagation library. Any changes should be
// considered in the upstream first. Please keep in sync.

/**
 * Represents a scope in which a {@link ScopedValue} is set for a particular Thread and
 * maintains a hierarchy between this instance and the parent.
 */
public class Scope implements AutoCloseable {

    private static final Logger log = Logger.getLogger(Scope.class.getName());

    final ScopedValue scopedValue;

    final Scope parentScope;

    private Scope(ScopedValue scopedValue, Scope parentScope) {
        log.log(INFO, () -> String.format("%s: open scope[%s]", scopedValue.get(), hashCode()));
        this.scopedValue = scopedValue;
        this.parentScope = parentScope;
    }

    /**
     * Create a new scope and set the value for this Thread.
     * @return newly created {@link Scope}
     */
    public static Scope open(ScopedValue value) {
        Scope scope = new Scope(value, ScopeHolder.get());
        ScopeHolder.set(scope);
        return scope;
    }

    @Override
    public void close() {
        if (parentScope == null) {
            log.log(INFO, () -> String.format("%s: remove scope[%s]", scopedValue.get(), hashCode()));
            ScopeHolder.remove();
        }
        else {
            log.log(INFO, () -> String.format("%s: close scope[%s] -> restore %s scope[%s]", scopedValue.get(),
                    hashCode(), parentScope.scopedValue.get(), parentScope.hashCode()));
            ScopeHolder.set(parentScope);
        }
    }

}
