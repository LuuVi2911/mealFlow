DROP TABLE kitchen_command_results;
ALTER TABLE restaurant_orders DROP CONSTRAINT ticket_cancelled_previous, DROP CONSTRAINT ticket_prepared_loss,
 DROP COLUMN prepared_loss, DROP COLUMN previous_status, DROP COLUMN reason;
