package com.distributedkv.distributedkvstore.config;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import com.distributedkv.distributedkvstore.service.RequestCounter;

@Component
public class RequestTrackingInterceptor implements HandlerInterceptor {

    private final RequestCounter counter;

    public RequestTrackingInterceptor(RequestCounter counter) {
        this.counter = counter;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        counter.incrementTotal();
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        if (response.getStatus() >= 200 && response.getStatus() < 400) {
            counter.incrementSuccess();
        } else {
            counter.incrementFailure();
        }
    }
}