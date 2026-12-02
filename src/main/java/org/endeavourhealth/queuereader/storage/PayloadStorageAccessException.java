package org.endeavourhealth.queuereader.storage;

/**
 * VHP: an exchange's payload files are stored somewhere this queue reader can't read (a location outside its own
 * {@code shared_storage_path}, set by an SFTP Reader configuration with its own {@code shared_storage_path}). The
 * message names the location and the access that's missing. Thrown by the queue reader's
 * {@code org.endeavourhealth.transform.common.ExchangeHelper} override before the transform starts, so the exchange
 * fails with this message in its transform audit and can be re-queued once access is set up.
 */
public class PayloadStorageAccessException extends IllegalStateException {

    public PayloadStorageAccessException(String message) {
        super(message);
    }

    public PayloadStorageAccessException(String message, Throwable cause) {
        super(message, cause);
    }
}
