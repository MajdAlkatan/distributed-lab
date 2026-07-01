import { Router, Request, Response } from 'express';
import { LoadBalancerService } from '../services/load-balancer.service';
import { LoadBalancerRequest } from '../types';

export default function lbRoutes(lbService: LoadBalancerService) {
  const router = Router();

  router.post('/select', async (req: Request, res: Response) => {
    try {
      const request = req.body as LoadBalancerRequest;
      const result = await lbService.selectServer(request);
      res.json(result);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.get('/servers', (req: Request, res: Response) => {
    res.json(lbService.getServers());
  });

  router.post('/reset', (req: Request, res: Response) => {
    lbService.reset();
    res.json({ message: 'Reset successful' });
  });

  return router;
}