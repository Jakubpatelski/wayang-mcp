/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

/** A mistake in the request. Its message is safe to show to the model; no other exception's message is. */
public class UserError extends RuntimeException {
    public UserError(String message) {
        super(message);
    }
}
