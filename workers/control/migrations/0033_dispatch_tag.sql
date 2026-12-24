ALTER TABLE queue_control ADD COLUMN dispatch_tag TEXT CHECK (dispatch_tag <> '');
