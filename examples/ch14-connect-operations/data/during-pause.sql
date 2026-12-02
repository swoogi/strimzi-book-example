INSERT INTO public.orders VALUES (1005, 'CREATED', 60000);
SELECT id, status, amount FROM public.orders WHERE id = 1005;
