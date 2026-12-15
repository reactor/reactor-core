/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;


/**
 * Reactive Stream signal types
 */
public enum SignalType {

	/**
	 * A signal when the subscription is triggered
	 */
	SUBSCRIBE,
	/**
	 * A signal when a request is made through the subscription
	 */
	REQUEST,
	/**
	 * A signal when the subscription is cancelled
	 */
	CANCEL,
	/**
	 * A signal when an operator receives a subscription
	 */
	ON_SUBSCRIBE,
	/**
	 * A signal when an operator receives an emitted value
	 */
	ON_NEXT,
	/**
	 * A signal when an operator receives an error
	 */
	ON_ERROR,
	/**
	 * A signal when an operator completes
	 */
	ON_COMPLETE,
	/**
	 * A signal when an operator completes
	 */
	AFTER_TERMINATE,
	/**
	 * A context read signal
	 */
	CURRENT_CONTEXT,
	/**
	 * A context update signal
	 */
	ON_CONTEXT;

	@Override
	public String toString() {
		switch (this) {
			case ON_SUBSCRIBE:
				return "onSubscribe";
			case ON_NEXT:
				return "onNext";
			case ON_ERROR:
				return "onError";
			case ON_COMPLETE:
				return "onComplete";
			case REQUEST:
				return "request";
			case CANCEL:
				return "cancel";
			case CURRENT_CONTEXT:
				return "currentContext";
			case ON_CONTEXT:
				return "onContextUpdate";
			case AFTER_TERMINATE:
				return "afterTerminate";
			default:
				return "subscribe";
		}
	}
}
