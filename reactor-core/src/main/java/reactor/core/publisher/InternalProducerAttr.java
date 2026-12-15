/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import reactor.core.Scannable;

class InternalProducerAttr extends Scannable.Attr<Boolean> {

	private InternalProducerAttr(Boolean defaultValue) {
		super(defaultValue);
	}

	static final InternalProducerAttr INSTANCE = new InternalProducerAttr(true);
}
