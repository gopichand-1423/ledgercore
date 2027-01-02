package com.ledgercore.account;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/** {@code code} is optional and generated when absent; {@code allowNegative} defaults to false. */
public record CreateAccountRequest(
        @Pattern(regexp = "[A-Za-z0-9._:-]{1,64}") String code,
        @NotBlank @Size(max = 200) String name,
        @NotNull AccountType type,
        @NotNull @Pattern(regexp = "[A-Z]{3}") String currency,
        Boolean allowNegative) {
}
