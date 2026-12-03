import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.dataformat.JsonLibrary;

public class HospitalDemo extends RouteBuilder {

    @Override
    public void configure() {
        from("file:inbox/a?includeExt=json&noop=true")
            .routeId("a-replicated-data")
            .unmarshal().json(JsonLibrary.Jackson)
            .process(exchange -> {
                Map<?, ?> visit = exchange.getMessage().getBody(Map.class);
                Properties profile = readProfile(
                    "scheduling-copy", (String) visit.get("patientId"));
                addPatientDetails(exchange, visit, profile);
            })
            .to("direct:accounting-a");

        from("file:inbox/b?includeExt=json&noop=true")
            .routeId("b-request-customer-data")
            .unmarshal().json(JsonLibrary.Jackson)
            .process(exchange -> {
                Map<?, ?> visit = exchange.getMessage().getBody(Map.class);
                String patientId = (String) visit.get("patientId");

                Properties profile = exchange.getContext().createFluentProducerTemplate()
                    .to("direct:customer-care-lookup")
                    .withBody(patientId)
                    .request(Properties.class);

                addPatientDetails(exchange, visit, profile);
            })
            .to("direct:accounting-b");

        from("direct:customer-care-lookup")
            .routeId("customer-care-lookup")
            .process(exchange -> {
                String patientId = exchange.getMessage().getBody(String.class);
                exchange.getMessage().setBody(
                    readProfile("customer-care-data", patientId));
            });

        from("file:inbox/c?includeExt=json&noop=true")
            .routeId("c-forward-visit-to-customer-care")
            .unmarshal().json(JsonLibrary.Jackson)
            .to("direct:customer-care-transform");

        from("direct:customer-care-transform")
            .routeId("customer-care-transform")
            .process(exchange -> {
                Map<?, ?> visit = exchange.getMessage().getBody(Map.class);
                Properties profile = readProfile(
                    "customer-care-data", (String) visit.get("patientId"));
                addPatientDetails(exchange, visit, profile);
            })
            .to("direct:accounting-c");

        from("direct:accounting-a")
            .marshal().json(JsonLibrary.Jackson)
            .to("file:outbox/a");

        from("direct:accounting-b")
            .marshal().json(JsonLibrary.Jackson)
            .to("file:outbox/b");

        from("direct:accounting-c")
            .marshal().json(JsonLibrary.Jackson)
            .to("file:outbox/c");
    }

    private Properties readProfile(String folder, String patientId) throws Exception {
        if (patientId == null || !patientId.matches("P[0-9]+")) {
            throw new IllegalArgumentException("Expected a patient ID such as P1001");
        }

        Properties profile = new Properties();
        Path profileFile = Path.of(folder, patientId + ".properties");

        try (Reader reader = Files.newBufferedReader(profileFile)) {
            profile.load(reader);
        }
        return profile;
    }

    private void addPatientDetails(
            Exchange exchange, Map<?, ?> visit, Properties profile) {
        Map<String, Object> accountingEvent = new LinkedHashMap<>();
        accountingEvent.put("patientId", visit.get("patientId"));
        accountingEvent.put("firstName", visit.get("firstName"));
        accountingEvent.put("visitDate", visit.get("visitDate"));
        accountingEvent.put("fullName", profile.getProperty("fullName"));
        accountingEvent.put("insuranceCarrier", profile.getProperty("insuranceCarrier"));
        accountingEvent.put("socialSecurityNumber", profile.getProperty("socialSecurityNumber"));
        exchange.getMessage().setBody(accountingEvent);
    }
}
