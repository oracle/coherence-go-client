/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package com.oracle.coherence.go.testing;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.Principal;
import java.util.Map;
import javax.management.remote.JMXPrincipal;
import javax.security.auth.Subject;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.CallbackHandler;
import javax.security.auth.callback.NameCallback;
import javax.security.auth.callback.PasswordCallback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.FailedLoginException;
import javax.security.auth.login.LoginException;
import javax.security.auth.spi.LoginModule;

/** Authenticates administrative requests inside the integration test cluster. */
public class TestManagementLoginModule implements LoginModule {
    private static final String USERNAME = "integration-test";
    private static final Path PASSWORD_FILE = Path.of("/run/secrets/test-management-password");

    private Subject subject;
    private CallbackHandler handler;
    private Principal principal;

    @Override
    public void initialize(Subject subject, CallbackHandler handler,
                           Map<String, ?> sharedState, Map<String, ?> options) {
        this.subject = subject;
        this.handler = handler;
    }

    @Override
    public boolean login() throws LoginException {
        NameCallback name = new NameCallback("Username");
        PasswordCallback password = new PasswordCallback("Password", false);
        try {
            handler.handle(new Callback[]{name, password});
            String expected = Files.readString(PASSWORD_FILE).strip();
            char[] supplied = password.getPassword();
            if (!USERNAME.equals(name.getName()) || expected.isEmpty() || supplied == null
                    || !MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                        new String(supplied).getBytes(StandardCharsets.UTF_8))) {
                throw new FailedLoginException("Invalid integration test credentials");
            }
            principal = new JMXPrincipal(USERNAME);
            return true;
        } catch (IOException | UnsupportedCallbackException e) {
            LoginException failure = new LoginException("Unable to authenticate the integration test client");
            failure.initCause(e);
            throw failure;
        } finally {
            password.clearPassword();
        }
    }

    @Override
    public boolean commit() {
        if (principal == null) {
            return false;
        }
        subject.getPrincipals().add(principal);
        return true;
    }

    @Override
    public boolean abort() {
        return logout();
    }

    @Override
    public boolean logout() {
        if (principal == null) {
            return false;
        }
        subject.getPrincipals().remove(principal);
        principal = null;
        return true;
    }
}
