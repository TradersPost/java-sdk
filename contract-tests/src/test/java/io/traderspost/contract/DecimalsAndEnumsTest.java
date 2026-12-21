package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.OrderSide;
import io.traderspost.model.OrderType;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

/** Decimals are text in answers and text or {@code BigDecimal} in inputs; an enum value the SDK does not know keeps its text both ways. */
class DecimalsAndEnumsTest {
    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    private static JsonNode json(CreateOrderInput input) throws Exception {
        return MAPPER.readTree(MAPPER.writeValueAsString(input));
    }

    private static CreateOrderInput order() {
        return new CreateOrderInput().symbol("AAPL").side(OrderSide.BUY).orderType(OrderType.LIMIT);
    }

    @Test
    void aBigDecimalIsSentAsTheExactPlainDecimalText() throws Exception {
        BigDecimal tenth = new BigDecimal("0.1");
        assertEquals("0.3", json(order().quantity(tenth.add(new BigDecimal("0.2")))).get("quantity").asText(), "decimal arithmetic, no float rounding");
        assertEquals("1000000000000000000000000000000", json(order().quantity(new BigDecimal("1E+30"))).get("quantity").asText(), "no scientific notation");
        assertEquals("0.000000000001", json(order().limitPrice(new BigDecimal("1E-12"))).get("limit_price").asText());
        assertEquals("150.50", json(order().limitPrice(new BigDecimal("150.50"))).get("limit_price").asText(), "the scale you gave is kept");
        assertEquals("-2.5", json(order().stopPrice(new BigDecimal("-2.5"))).get("stop_price").asText());
        assertEquals("1234567890.123456789", json(order().notional(new BigDecimal("1234567890.123456789"))).get("notional").asText());
    }

    @Test
    void aNegativeZeroIsNormalizedToZero() throws Exception {
        assertEquals("0.0", json(order().quantity(new BigDecimal("-0.0"))).get("quantity").asText());
        assertFalse(json(order().quantity(new BigDecimal("-0"))).get("quantity").asText().startsWith("-"));
    }

    @Test
    void aStringStillGoesInAsItIsAndNullClearsTheField() throws Exception {
        assertEquals("10", json(order().quantity("10")).get("quantity").asText());
        assertEquals(null, order().quantity((BigDecimal) null).getQuantity());
    }

    @Test
    void anEnumValueTheSdkDoesNotKnowIsSentBackAsReceived() throws Exception {
        CreateOrderInput input = order().side(OrderSide.fromValue("brand_new_side"));

        assertEquals("brand_new_side", input.getSide().getValue());
        assertEquals("brand_new_side", json(input).get("side").asText());

        CreateOrderInput read = MAPPER.readValue("{\"symbol\":\"AAPL\",\"side\":\"brand_new_side\"}", CreateOrderInput.class);
        assertEquals("brand_new_side", read.getSide().getValue());
        assertEquals("brand_new_side", json(read).get("side").asText());
    }
}
