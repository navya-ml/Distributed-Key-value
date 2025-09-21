package com.distributedkv.distributedkvstore.service;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import java.util.concurrent.atomic.AtomicInteger;

@Component
// @Profile("master")
public class RequestCounter {
    private final AtomicInteger total = new AtomicInteger(0);
    private final AtomicInteger success = new AtomicInteger(0);
    private final AtomicInteger failure = new AtomicInteger(0);

    public void incrementTotal() { total.incrementAndGet(); }
    public void incrementSuccess() { success.incrementAndGet(); }
    public void incrementFailure() { failure.incrementAndGet(); }

    public int getTotal() { return total.get(); }
    public int getSuccess() { return success.get(); }
    public int getFailure() { return failure.get(); }
}
