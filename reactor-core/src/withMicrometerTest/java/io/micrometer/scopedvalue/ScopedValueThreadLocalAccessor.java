/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package io.micrometer.scopedvalue;

import io.micrometer.context.ThreadLocalAccessor;

// NOTE: This is a copy from the context-propagation library. Any changes should be
// considered in the upstream first. Please keep in sync.

/**
 * Accessor for {@link ScopedValue}.
 *
 * @author Dariusz Jędrzejczyk
 */
public class ScopedValueThreadLocalAccessor implements ThreadLocalAccessor<ScopedValue> {

    /**
     * The key used for registrations in {@link io.micrometer.context.ContextRegistry}.
     */
    public static final String KEY = "svtla";

    @Override
    public Object key() {
        return KEY;
    }

    @Override
    public ScopedValue getValue() {
        return ScopeHolder.currentValue();
    }

    @Override
    public void setValue(ScopedValue value) {
        Scope.open(value);
    }

    @Override
    public void setValue() {
        Scope.open(ScopedValue.nullValue());
    }

    @Override
    public void restore(ScopedValue previousValue) {
        Scope currentScope = ScopeHolder.get();
        if (currentScope != null) {
            if (currentScope.parentScope == null || currentScope.parentScope.scopedValue != previousValue) {
                throw new RuntimeException("Restoring to a different previous scope than expected!");
            }
            currentScope.close();
        }
        else {
            throw new RuntimeException("Restoring to previous scope, but current is missing.");
        }
    }

    @Override
    public void restore() {
        Scope currentScope = ScopeHolder.get();
        if (currentScope != null) {
            currentScope.close();
        }
        else {
            throw new RuntimeException("Restoring to previous scope, but current is missing.");
        }
    }

}
