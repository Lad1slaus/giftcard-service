package dev.giftcard;

import java.net.URI;
import java.util.List;
import java.util.UUID;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/cards")
class CardController {
    private final CardService cards;

    CardController(CardService cards) {
        this.cards = cards;
    }

    @PostMapping
    ResponseEntity<CardService.Card> issue(@Valid @RequestBody Amount request) {
        var card = cards.issue(request.amount());
        return ResponseEntity.created(URI.create("/cards/" + card.id())).body(card);
    }

    @GetMapping("/{cardId}")
    CardService.Card balance(@PathVariable UUID cardId) {
        return cards.balance(cardId);
    }

    @PostMapping("/{cardId}/redemptions")
    CardService.Operation redeem(
            @PathVariable UUID cardId,
            @RequestHeader("Idempotency-Key") @Pattern(regexp = "[A-Za-z0-9._:-]{1,128}") String key,
            @Valid @RequestBody Amount request) {
        return cards.redeem(cardId, request.amount(), key);
    }

    @GetMapping("/{cardId}/operations")
    List<CardService.Operation> history(
            @PathVariable UUID cardId,
            @RequestParam(defaultValue = "50") @Min(1) @Max(100) int limit,
            @RequestParam(defaultValue = "0") @PositiveOrZero long offset) {
        return cards.history(cardId, limit, offset);
    }

    record Amount(@NotNull @Positive Long amount) {}
}
