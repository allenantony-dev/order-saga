package com.ordersaga.payments;

import java.net.URI;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class WalletController {

    // 100 crore rupees per request. Filling a long would take over 90 million of these.
    private static final long MAX_AMOUNT_PAISE = 100_000_000_000L;

    private final WalletRepository wallets;

    public WalletController(WalletRepository wallets) {
        this.wallets = wallets;
    }

    public record CreateWalletRequest(
            @NotNull @Positive Long customerId,
            @NotNull @PositiveOrZero @Max(MAX_AMOUNT_PAISE) Long balancePaise) {
    }

    public record TopUpRequest(@NotNull @Positive @Max(MAX_AMOUNT_PAISE) Long amountPaise) {
    }

    @PostMapping("/wallets")
    public ResponseEntity<Wallet> create(@Valid @RequestBody CreateWalletRequest request) {
        Wallet wallet = wallets.create(request.customerId(), request.balancePaise())
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.CONFLICT,
                        "Customer " + request.customerId() + " already has a wallet"));
        return ResponseEntity.created(URI.create("/wallets/" + wallet.customerId())).body(wallet);
    }

    @GetMapping("/wallets/{customerId}")
    public Wallet get(@PathVariable long customerId) {
        return wallets.find(customerId).orElseThrow(() -> notFound(customerId));
    }

    @PostMapping("/wallets/{customerId}/topup")
    public Wallet topUp(@PathVariable long customerId, @Valid @RequestBody TopUpRequest request) {
        return wallets.topUp(customerId, request.amountPaise()).orElseThrow(() -> notFound(customerId));
    }

    private static ResponseStatusException notFound(long customerId) {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Customer " + customerId + " has no wallet");
    }
}
