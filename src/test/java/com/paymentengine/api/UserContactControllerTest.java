package com.paymentengine.api;

import com.paymentengine.config.ApiKeyFilter;
import com.paymentengine.config.PaymentEngineProperties;
import com.paymentengine.notification.UserContactRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.transaction.CannotCreateTransactionException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = UserContactController.class,
        properties = "payment-engine.api-keys.test=" + UserContactControllerTest.API_KEY)
@EnableConfigurationProperties(PaymentEngineProperties.class)
class UserContactControllerTest {

    static final String API_KEY = "test-key-0123456789-0123456789-0123";
    private static final String PATH = "/api/users/usr_1/contact";

    @Autowired
    private MockMvc mvc;

    @MockBean
    private UserContactRepository contacts;

    @Test
    void savesAndReturnsTheContact() throws Exception {
        save("""
                {"email": "a@example.com", "phone": "+919876543210"}""")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.userId").value("usr_1"))
                .andExpect(jsonPath("$.email").value("a@example.com"))
                .andExpect(jsonPath("$.phone").value("+919876543210"));

        verify(contacts).upsert("usr_1", "a@example.com", "+919876543210");
    }

    @Test
    void rejectsInvalidContacts() throws Exception {
        save("""
                {"email": "not-an-email", "phone": "9876543210"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.email").exists())
                .andExpect(jsonPath("$.errors.phone").exists());
        save("""
                {"email": "", "phone": ""}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.email").exists())
                .andExpect(jsonPath("$.errors.phone").exists());
        save("{}").andExpect(status().isBadRequest()).andExpect(jsonPath("$.detail").exists());

        verifyNoInteractions(contacts);
    }

    @Test
    void deletesAContact() throws Exception {
        mvc.perform(delete(PATH).header(ApiKeyFilter.HEADER, API_KEY)).andExpect(status().isNoContent());

        verify(contacts).deleteById("usr_1");
    }

    @Test
    void needsAnApiKey() throws Exception {
        mvc.perform(delete(PATH)).andExpect(status().isUnauthorized());

        verifyNoInteractions(contacts);
    }

    @Test
    void returns503WhenTheDatabaseIsDown() throws Exception {
        doThrow(new CannotCreateTransactionException("down")).when(contacts).upsert(any(), any(), any());

        save("""
                {"email": "a@example.com"}""").andExpect(status().isServiceUnavailable());
    }

    private ResultActions save(String body) throws Exception {
        return mvc.perform(put(PATH).header(ApiKeyFilter.HEADER, API_KEY)
                .contentType(MediaType.APPLICATION_JSON).content(body));
    }
}
