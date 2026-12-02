BEGIN;

INSERT INTO public.orders (id, status, amount)
SELECT 1008, 'CREATED', 96000
WHERE NOT EXISTS (SELECT 1 FROM public.orders WHERE id = 1008)
ON CONFLICT (id) DO NOTHING;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM public.orders
    WHERE id = 1008 AND status = 'CREATED' AND amount = 96000
    FOR UPDATE
  ) THEN
    RAISE EXCEPTION 'STOP: Expected order 1008 with status CREATED and amount 96000.';
  END IF;
END;
$$;

SELECT id, status, amount FROM public.orders WHERE id = 1008;
COMMIT;
