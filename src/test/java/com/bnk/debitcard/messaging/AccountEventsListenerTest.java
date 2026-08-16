package com.bnk.debitcard.messaging;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.bnk.debitcard.model.LinkedAccount;
import com.bnk.debitcard.repository.LinkedAccountRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;

/**
 * Pruebas unitarias del consumidor {@link AccountEventsListener}.
 *
 * <p>Verifica que un evento {@code bnk.account.created} válido persiste la cuenta en el
 * read-model y que un payload inválido no produce guardado.</p>
 *
 * @author BNK event-builder
 */
@ExtendWith(MockitoExtension.class)
class AccountEventsListenerTest {

    @Mock
    private LinkedAccountRepository linkedAccountRepository;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private AccountEventsListener listener;

    @BeforeEach
    void setUp() {
        listener = new AccountEventsListener(objectMapper, linkedAccountRepository);
    }

    @Test
    void onAccountCreatedShouldPersistLinkedAccount() {
        given(linkedAccountRepository.save(any(LinkedAccount.class)))
            .willReturn(Mono.just(new LinkedAccount()));

        String json = "{\"accountId\":\"acc-1\",\"clientId\":\"client-1\","
            + "\"type\":\"AHORRO\",\"number\":\"ACC-001\"}";

        listener.onAccountCreated(json);

        ArgumentCaptor<LinkedAccount> captor = ArgumentCaptor.forClass(LinkedAccount.class);
        verify(linkedAccountRepository).save(captor.capture());
        LinkedAccount saved = captor.getValue();
        org.assertj.core.api.Assertions.assertThat(saved.getAccountId()).isEqualTo("acc-1");
        org.assertj.core.api.Assertions.assertThat(saved.getClientId()).isEqualTo("client-1");
        org.assertj.core.api.Assertions.assertThat(saved.getType()).isEqualTo("AHORRO");
        org.assertj.core.api.Assertions.assertThat(saved.getNumber()).isEqualTo("ACC-001");
    }

    @Test
    void onAccountCreatedShouldIgnoreInvalidPayload() {
        listener.onAccountCreated("{not-valid-json");

        verify(linkedAccountRepository, never()).save(any());
    }
}
