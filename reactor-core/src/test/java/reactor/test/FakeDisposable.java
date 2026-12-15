/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.test;

import org.jspecify.annotations.Nullable;
import reactor.core.Disposable;
import reactor.core.Scannable;

/**
 * @author Simon Baslé
 */
public class FakeDisposable implements Disposable, Scannable {

	public volatile int disposed;

	@Override
	public boolean isDisposed() {
		return disposed > 0;
	}

	@Override
	public void dispose() {
		disposed++;
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.BUFFERED) return disposed;
		return null;
	}
}
