INSERT INTO public.orders VALUES (1004, 'CREATED', 48000);
SELECT id, status, amount FROM public.orders WHERE id = 1004;
